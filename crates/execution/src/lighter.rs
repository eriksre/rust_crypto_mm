use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString, c_char, c_int, c_longlong, c_void};
use std::fmt;
use std::future::Future;
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;

use async_trait::async_trait;
use futures_util::{SinkExt, StreamExt};
use libloading::{Library, Symbol};
use mm_core::{
    CancelRequest, ClientOrderId, ExchangeOrderId, ExecutionGateway, ExecutionReport, GatewayError,
    MonotonicClock, OrderAck, OrderIntent, OrderStatus, Price, Qty, SCALE, Side, SymbolId,
    TimeInForce, VenueId, parse_fixed_e8,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, error, info, warn};

use crate::ws_util::{
    connect_ws_with_timeout, jittered_backoff, unix_timestamp_ns, unix_timestamp_secs,
};

pub const LIGHTER_DEFAULT_REST_BASE: &str = "https://mainnet.zklighter.elliot.ai";
pub const LIGHTER_DEFAULT_WS_URL: &str = "wss://mainnet.zklighter.elliot.ai/stream";
pub const LIGHTER_MAINNET_CHAIN_ID: i32 = 304;

pub const LIGHTER_TX_TYPE_CREATE_ORDER: u8 = 14;
pub const LIGHTER_TX_TYPE_CANCEL_ORDER: u8 = 15;
pub const LIGHTER_ORDER_EXPIRY_DEFAULT: i64 = -1;
pub const LIGHTER_RATE_LIMIT_CODE: i64 = 23_000;

const LIGHTER_GREETING_TIMEOUT: Duration = Duration::from_secs(5);
const LIGHTER_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(20);
/// Two missed 20 s heartbeats plus slack: a socket silent this long is treated as dead.
const LIGHTER_READ_IDLE_TIMEOUT: Duration =
    Duration::from_secs(2 * LIGHTER_HEARTBEAT_INTERVAL.as_secs() + 10);
/// `sendtxbatch` acceptance is not execution: after a kill-switch `cancel_all`, re-query active
/// orders this many times (spaced by the delay) before reporting the market clear.
const LIGHTER_CANCEL_ALL_VERIFY_ATTEMPTS: u32 = 5;
const LIGHTER_CANCEL_ALL_VERIFY_DELAY: Duration = Duration::from_millis(100);
const LIGHTER_AUTH_TOKEN_TTL_SECS: i64 = 600;
/// Default re-subscription cadence with a fresh auth token (well inside the 600s TTL).
const LIGHTER_DEFAULT_AUTH_REFRESH: Duration = Duration::from_secs(300);
const MAX_PENDING_REPORTS: usize = 4096;
const MAX_TRACKED_ORDER_INDICES: usize = 10_000;
const LIGHTER_MAX_CANCEL_BATCH_SIZE: usize = 20;
const WS_OUTBOUND_QUEUE_CAP: usize = 512;
const FFI_QUEUE_CAP: usize = 128;
const TOKEN_SCALE_NS: u128 = 1_000_000_000;

// ============================================================================
// Native Signer Dynamic Library Discovery & Validation
// ============================================================================

/// Auto-detects the host OS/architecture native signer shared library filename under `libs/lighter/`.
pub fn default_signer_library_filename() -> Result<&'static str, GatewayError> {
    #[cfg(all(target_os = "macos", target_arch = "aarch64"))]
    {
        Ok("signer-arm64.dylib")
    }
    #[cfg(all(target_os = "linux", target_arch = "aarch64"))]
    {
        Ok("signer-arm64.so")
    }
    #[cfg(all(target_os = "linux", target_arch = "x86_64"))]
    {
        Ok("signer-amd64.so")
    }
    #[cfg(not(any(
        all(target_os = "macos", target_arch = "aarch64"),
        all(target_os = "linux", target_arch = "aarch64"),
        all(target_os = "linux", target_arch = "x86_64"),
    )))]
    {
        Err(GatewayError::Internal(
            "unsupported OS/architecture for Lighter native signer library".to_string(),
        ))
    }
}

/// Resolves the platform-appropriate Lighter native signer path inside `libs_dir`.
pub fn resolve_signer_library_path(libs_dir: impl AsRef<Path>) -> Result<PathBuf, GatewayError> {
    let filename = default_signer_library_filename()?;
    Ok(libs_dir.as_ref().join(filename))
}

/// Validates that the target library file exists and carries the expected Mach-O (macOS) or
/// ELF (Linux) magic header bytes, catching misconfigured `.dylib`/`.so` paths before `dlopen`.
pub fn validate_signer_binary_magic(path: &Path) -> Result<(), GatewayError> {
    if !path.exists() {
        return Err(GatewayError::Internal(format!(
            "Lighter native signer library not found at '{}'",
            path.display()
        )));
    }
    let mut file = std::fs::File::open(path).map_err(|e| {
        GatewayError::Internal(format!(
            "failed to open Lighter signer library '{}': {e}",
            path.display()
        ))
    })?;
    let mut magic = [0u8; 4];
    file.read_exact(&mut magic).map_err(|e| {
        GatewayError::Internal(format!(
            "failed to read header bytes from '{}': {e}",
            path.display()
        ))
    })?;
    let magic_be = u32::from_be_bytes(magic);
    let magic_le = u32::from_le_bytes(magic);
    let is_macho = matches!(
        magic_be,
        0xCFFAEDFE | 0xFEEDFACF | 0xCAFEBABE | 0xBEBAFECA
    ) || matches!(magic_le, 0xCFFAEDFE | 0xFEEDFACF);

    #[cfg(target_os = "macos")]
    {
        if !is_macho {
            return Err(GatewayError::Internal(format!(
                "Lighter signer '{}' is not a valid Mach-O binary (magic={magic:02X?})",
                path.display()
            )));
        }
    }
    #[cfg(not(target_os = "macos"))]
    {
        let is_elf = magic == [0x7F, b'E', b'L', b'F'];
        if is_macho {
            return Err(GatewayError::Internal(format!(
                "Lighter signer '{}' has Mach-O magic ({magic:02X?}) on a non-macOS host; point to .so instead of .dylib",
                path.display()
            )));
        }
        if !is_elf {
            return Err(GatewayError::Internal(format!(
                "Lighter signer '{}' is not a valid ELF shared library (magic={magic:02X?})",
                path.display()
            )));
        }
    }
    Ok(())
}

// ============================================================================
// Signer Trait & Dedicated-Thread C FFI Wrapper (`libloading`)
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LighterCreateOrderSignReq {
    pub market_index: u16,
    pub client_order_index: i64,
    pub base_amount: i64,
    pub price: u32,
    pub is_ask: bool,
    pub tif: TimeInForce,
    pub reduce_only: bool,
    pub nonce: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LighterCancelOrderSignReq {
    pub market_index: u16,
    pub cancel_index: i64,
    pub nonce: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedLighterTx {
    pub tx_type: u8,
    pub tx_info: String,
    pub tx_hash: String,
}

#[async_trait]
pub trait LighterSigner: Send + Sync {
    async fn sign_create_order(
        &self,
        req: LighterCreateOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError>;

    async fn sign_cancel_order(
        &self,
        req: LighterCancelOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError>;

    async fn create_auth_token(&self, deadline_unix_secs: i64) -> Result<String, GatewayError>;
}

#[repr(C)]
struct SignerResp {
    str_ptr: *mut c_char,
    err: *mut c_char,
}

#[repr(C)]
struct SignedTxRespV1 {
    tx_type: u8,
    tx_info: *mut c_char,
    tx_hash: *mut c_char,
    message_to_sign: *mut c_char,
    err: *mut c_char,
}

type FnCreateClient = unsafe extern "C" fn(
    *const c_char,
    *const c_char,
    c_int,
    c_int,
    c_longlong,
) -> *mut c_char;
type FnCheckClient = unsafe extern "C" fn(c_int, c_longlong) -> *mut c_char;
type FnSwitchApiKey = unsafe extern "C" fn(c_int) -> *mut c_char;
type FnSignCreateOrderV1 = unsafe extern "C" fn(
    c_int,
    c_longlong,
    c_longlong,
    c_int,
    c_int,
    c_int,
    c_int,
    c_int,
    c_int,
    c_longlong,
    c_longlong,
    c_int,
    c_longlong,
) -> SignedTxRespV1;
type FnSignCancelOrderV1 =
    unsafe extern "C" fn(c_int, c_longlong, c_longlong, c_int, c_longlong) -> SignedTxRespV1;
type FnCreateAuthTokenV1 = unsafe extern "C" fn(c_longlong, c_int, c_longlong) -> SignerResp;
type FnSignCreateOrderV0 = unsafe extern "C" fn(
    c_int,
    c_longlong,
    c_longlong,
    c_int,
    c_int,
    c_int,
    c_int,
    c_int,
    c_int,
    c_longlong,
    c_longlong,
) -> SignerResp;
type FnSignCancelOrderV0 = unsafe extern "C" fn(c_int, c_longlong, c_longlong) -> SignerResp;
type FnCreateAuthTokenV0 = unsafe extern "C" fn(c_longlong) -> SignerResp;

/// A signing request for the FFI thread, always naming the API key to sign with.
enum SignerCmd {
    CreateOrder {
        api_key_index: i32,
        req: LighterCreateOrderSignReq,
        reply: oneshot::Sender<Result<SignedLighterTx, GatewayError>>,
    },
    CancelOrder {
        api_key_index: i32,
        req: LighterCancelOrderSignReq,
        reply: oneshot::Sender<Result<SignedLighterTx, GatewayError>>,
    },
    AuthToken {
        api_key_index: i32,
        deadline_unix_secs: i64,
        reply: oneshot::Sender<Result<String, GatewayError>>,
    },
}

/// One Lighter API key: its index on the account and its private key (redacted in `Debug`).
pub struct LighterApiKey {
    pub api_key_index: i32,
    pub private_key_hex: String,
}

impl fmt::Debug for LighterApiKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LighterApiKey")
            .field("api_key_index", &self.api_key_index)
            .field("private_key_hex", &"[REDACTED]")
            .finish()
    }
}

/// Safe async wrapper around `libs/lighter/signer-*.{dylib,so}` isolating all cgo/FFI calls on a
/// dedicated OS worker thread so Tokio runtime threads are never blocked.
pub struct LighterNativeSigner {
    tx: mpsc::Sender<SignerCmd>,
    account_index: i64,
    api_key_index: i32,
}

impl fmt::Debug for LighterNativeSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LighterNativeSigner")
            .field("account_index", &self.account_index)
            .field("api_key_index", &self.api_key_index)
            .finish()
    }
}

impl LighterNativeSigner {
    /// Loads the native signer shared library ONCE on a dedicated OS thread and registers every
    /// key in `keys` with it (`CreateClient` + `CheckClient` per key). Returns one signer per key,
    /// in the same order, all sharing that thread: FFI calls are serialized, so two keys can never
    /// interleave (the legacy ABI selects the key with a process-global `SwitchApiKey`) and Tokio
    /// threads are never blocked. Fails loudly if the library is missing or the wrong binary
    /// format, if `keys` is empty, repeats an index, or holds an empty key, or if any client
    /// fails to initialize.
    pub fn load_keys(
        library_path: impl AsRef<Path>,
        base_url: String,
        chain_id: i32,
        account_index: i64,
        keys: Vec<LighterApiKey>,
    ) -> Result<Vec<Self>, GatewayError> {
        let lib_path = library_path.as_ref().to_path_buf();
        validate_signer_binary_magic(&lib_path)?;
        if keys.is_empty() {
            return Err(GatewayError::InvalidRequest(
                "Lighter signer needs at least one API key".to_string(),
            ));
        }
        let mut seen = std::collections::HashSet::with_capacity(keys.len());
        for key in &keys {
            if key.private_key_hex.trim().is_empty() {
                return Err(GatewayError::Auth(format!(
                    "Lighter API private key for api_key_index {} must be non-empty",
                    key.api_key_index
                )));
            }
            if !seen.insert(key.api_key_index) {
                return Err(GatewayError::InvalidRequest(format!(
                    "Lighter api_key_index {} is listed twice; each key needs its own index",
                    key.api_key_index
                )));
            }
        }
        let key_indices: Vec<i32> = keys.iter().map(|k| k.api_key_index).collect();

        let (cmd_tx, cmd_rx) = mpsc::channel::<SignerCmd>(FFI_QUEUE_CAP);
        let (init_tx, init_rx) = std_mpsc::sync_channel::<Result<(), GatewayError>>(1);

        std::thread::Builder::new()
            .name("lighter-ffi-signer".to_string())
            .spawn(move || {
                Self::worker_loop(
                    lib_path,
                    base_url,
                    chain_id,
                    account_index,
                    keys,
                    init_tx,
                    cmd_rx,
                );
            })
            .map_err(|e| {
                GatewayError::Internal(format!("spawn lighter-ffi-signer OS thread: {e}"))
            })?;

        init_rx.recv().map_err(|_| {
            GatewayError::Internal("lighter-ffi-signer thread terminated during init".to_string())
        })??;

        Ok(key_indices
            .into_iter()
            .map(|api_key_index| Self {
                tx: cmd_tx.clone(),
                account_index,
                api_key_index,
            })
            .collect())
    }

    fn worker_loop(
        lib_path: PathBuf,
        base_url: String,
        chain_id: i32,
        account_index: i64,
        keys: Vec<LighterApiKey>,
        init_tx: std_mpsc::SyncSender<Result<(), GatewayError>>,
        mut cmd_rx: mpsc::Receiver<SignerCmd>,
    ) {
        // SAFETY: Library path was magic-validated and exports the documented lighter-go C ABI.
        let lib = match unsafe { Library::new(&lib_path) } {
            Ok(lib) => lib,
            Err(e) => {
                let _ = init_tx.send(Err(GatewayError::Internal(format!(
                    "dlopen Lighter signer '{}' failed: {e}",
                    lib_path.display()
                ))));
                return;
            }
        };

        let init_res = keys.iter().try_for_each(|key| {
            let api_key_index = key.api_key_index;
            let c_url = CString::new(base_url.as_str())
                .map_err(|e| GatewayError::InvalidRequest(format!("invalid base_url: {e}")))?;
            let c_key = CString::new(key.private_key_hex.as_str()).map_err(|e| {
                GatewayError::Auth(format!(
                    "invalid private key for api_key_index {api_key_index}: {e}"
                ))
            })?;

            unsafe {
                let create_client: Symbol<'_, FnCreateClient> =
                    lib.get(b"CreateClient\0").map_err(|e| {
                        GatewayError::Internal(format!("missing symbol CreateClient: {e}"))
                    })?;
                let err_ptr = create_client(
                    c_url.as_ptr(),
                    c_key.as_ptr(),
                    chain_id as c_int,
                    api_key_index as c_int,
                    account_index as c_longlong,
                );
                if let Some(err_str) = take_c_string(err_ptr) {
                    return Err(GatewayError::Auth(format!(
                        "Lighter CreateClient failed for api_key_index {api_key_index}: {err_str}"
                    )));
                }

                // CheckClient with bounded exponential backoff on 429 / code 23000.
                if let Ok(check_client) = lib.get::<FnCheckClient>(b"CheckClient\0") {
                    for attempt in 0..4u32 {
                        let err_ptr =
                            check_client(api_key_index as c_int, account_index as c_longlong);
                        let Some(err_str) = take_c_string(err_ptr) else {
                            break;
                        };
                        let transient = err_str.contains("429") || err_str.contains("23000");
                        if !transient || attempt == 3 {
                            return Err(GatewayError::Auth(format!(
                                "Lighter CheckClient failed for api_key_index {api_key_index}: {err_str}"
                            )));
                        }
                        let delay = jittered_backoff(
                            Duration::from_millis(250),
                            attempt,
                            Duration::from_secs(3),
                        );
                        std::thread::sleep(delay);
                    }
                }
            }
            Ok(())
        });
        drop(keys);

        let init_ok = init_res.is_ok();
        let _ = init_tx.send(init_res);
        if !init_ok {
            return;
        }

        // Detect V1 ABI vs legacy V0 ABI.
        let use_v1 = unsafe { lib.get::<FnSwitchApiKey>(b"SwitchApiKey\0").is_err() };

        while let Some(cmd) = cmd_rx.blocking_recv() {
            match cmd {
                SignerCmd::CreateOrder {
                    api_key_index,
                    req,
                    reply,
                } => {
                    let res = unsafe {
                        ffi_sign_create_order(&lib, use_v1, req, api_key_index, account_index)
                    };
                    let _ = reply.send(res);
                }
                SignerCmd::CancelOrder {
                    api_key_index,
                    req,
                    reply,
                } => {
                    let res = unsafe {
                        ffi_sign_cancel_order(&lib, use_v1, req, api_key_index, account_index)
                    };
                    let _ = reply.send(res);
                }
                SignerCmd::AuthToken {
                    api_key_index,
                    deadline_unix_secs,
                    reply,
                } => {
                    let res = unsafe {
                        ffi_create_auth_token(
                            &lib,
                            use_v1,
                            deadline_unix_secs,
                            api_key_index,
                            account_index,
                        )
                    };
                    let _ = reply.send(res);
                }
            }
        }
    }
}

#[async_trait]
impl LighterSigner for LighterNativeSigner {
    async fn sign_create_order(
        &self,
        req: LighterCreateOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SignerCmd::CreateOrder {
                api_key_index: self.api_key_index,
                req,
                reply,
            })
            .await
            .map_err(|_| GatewayError::Internal("Lighter signer thread disconnected".into()))?;
        rx.await
            .map_err(|_| GatewayError::Internal("Lighter signer reply dropped".into()))?
    }

    async fn sign_cancel_order(
        &self,
        req: LighterCancelOrderSignReq,
    ) -> Result<SignedLighterTx, GatewayError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SignerCmd::CancelOrder {
                api_key_index: self.api_key_index,
                req,
                reply,
            })
            .await
            .map_err(|_| GatewayError::Internal("Lighter signer thread disconnected".into()))?;
        rx.await
            .map_err(|_| GatewayError::Internal("Lighter signer reply dropped".into()))?
    }

    async fn create_auth_token(&self, deadline_unix_secs: i64) -> Result<String, GatewayError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SignerCmd::AuthToken {
                api_key_index: self.api_key_index,
                deadline_unix_secs,
                reply,
            })
            .await
            .map_err(|_| GatewayError::Internal("Lighter signer thread disconnected".into()))?;
        rx.await
            .map_err(|_| GatewayError::Internal("Lighter signer reply dropped".into()))?
    }
}

unsafe fn take_c_string(ptr: *mut c_char) -> Option<String> {
    if ptr.is_null() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(ptr) }
        .to_string_lossy()
        .into_owned();
    unsafe { libc::free(ptr as *mut c_void) };
    if s.is_empty() { None } else { Some(s) }
}

/// Maps [`TimeInForce`] to the signer's `tif` code. Lighter has no fill-or-kill; `Fok` fails
/// loudly instead of being silently downgraded to IOC (which could leave a partial fill).
fn lighter_tif_code(tif: TimeInForce) -> Result<c_int, GatewayError> {
    match tif {
        TimeInForce::Ioc => Ok(0),
        TimeInForce::Gtc => Ok(1),
        TimeInForce::PostOnly => Ok(2),
        TimeInForce::Fok => Err(GatewayError::InvalidRequest(
            "Lighter does not support FOK orders; use IOC explicitly".to_string(),
        )),
    }
}

unsafe fn ffi_sign_create_order(
    lib: &Library,
    use_v1: bool,
    req: LighterCreateOrderSignReq,
    api_key_idx: i32,
    account_idx: i64,
) -> Result<SignedLighterTx, GatewayError> {
    let tif_code = lighter_tif_code(req.tif)?;
    if use_v1 {
        let func: Symbol<'_, FnSignCreateOrderV1> = unsafe { lib.get(b"SignCreateOrder\0") }
            .map_err(|e| GatewayError::Internal(format!("missing SignCreateOrder: {e}")))?;
        let resp = unsafe {
            func(
                req.market_index as c_int,
                req.client_order_index as c_longlong,
                req.base_amount as c_longlong,
                req.price as c_int,
                c_int::from(req.is_ask),
                0, // Limit
                tif_code,
                c_int::from(req.reduce_only),
                0, // trigger_price
                LIGHTER_ORDER_EXPIRY_DEFAULT as c_longlong,
                req.nonce as c_longlong,
                api_key_idx as c_int,
                account_idx as c_longlong,
            )
        };
        let _msg_to_sign = unsafe { take_c_string(resp.message_to_sign) };
        let err = unsafe { take_c_string(resp.err) };
        let tx_info = unsafe { take_c_string(resp.tx_info) };
        let tx_hash = unsafe { take_c_string(resp.tx_hash) }.unwrap_or_default();
        if let Some(e) = err {
            return Err(GatewayError::Internal(format!("SignCreateOrder error: {e}")));
        }
        let tx_info = tx_info.ok_or_else(|| {
            GatewayError::Internal("SignCreateOrder returned null tx_info".to_string())
        })?;
        Ok(SignedLighterTx {
            tx_type: if resp.tx_type != 0 {
                resp.tx_type
            } else {
                LIGHTER_TX_TYPE_CREATE_ORDER
            },
            tx_info,
            tx_hash,
        })
    } else {
        if let Ok(switch) = unsafe { lib.get::<FnSwitchApiKey>(b"SwitchApiKey\0") } {
            let err_ptr = unsafe { switch(api_key_idx as c_int) };
            if let Some(e) = unsafe { take_c_string(err_ptr) } {
                return Err(GatewayError::Auth(format!("SwitchApiKey error: {e}")));
            }
        }
        let func: Symbol<'_, FnSignCreateOrderV0> = unsafe { lib.get(b"SignCreateOrder\0") }
            .map_err(|e| GatewayError::Internal(format!("missing SignCreateOrder V0: {e}")))?;
        let resp = unsafe {
            func(
                req.market_index as c_int,
                req.client_order_index as c_longlong,
                req.base_amount as c_longlong,
                req.price as c_int,
                c_int::from(req.is_ask),
                0,
                tif_code,
                c_int::from(req.reduce_only),
                0,
                LIGHTER_ORDER_EXPIRY_DEFAULT as c_longlong,
                req.nonce as c_longlong,
            )
        };
        let err = unsafe { take_c_string(resp.err) };
        let tx_info = unsafe { take_c_string(resp.str_ptr) };
        if let Some(e) = err {
            return Err(GatewayError::Internal(format!(
                "SignCreateOrder V0 error: {e}"
            )));
        }
        let tx_info = tx_info.ok_or_else(|| {
            GatewayError::Internal("SignCreateOrder V0 returned null tx_info".to_string())
        })?;
        Ok(SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CREATE_ORDER,
            tx_info,
            tx_hash: String::new(),
        })
    }
}

unsafe fn ffi_sign_cancel_order(
    lib: &Library,
    use_v1: bool,
    req: LighterCancelOrderSignReq,
    api_key_idx: i32,
    account_idx: i64,
) -> Result<SignedLighterTx, GatewayError> {
    if use_v1 {
        let func: Symbol<'_, FnSignCancelOrderV1> = unsafe { lib.get(b"SignCancelOrder\0") }
            .map_err(|e| GatewayError::Internal(format!("missing SignCancelOrder: {e}")))?;
        let resp = unsafe {
            func(
                req.market_index as c_int,
                req.cancel_index as c_longlong,
                req.nonce as c_longlong,
                api_key_idx as c_int,
                account_idx as c_longlong,
            )
        };
        let _msg_to_sign = unsafe { take_c_string(resp.message_to_sign) };
        let err = unsafe { take_c_string(resp.err) };
        let tx_info = unsafe { take_c_string(resp.tx_info) };
        let tx_hash = unsafe { take_c_string(resp.tx_hash) }.unwrap_or_default();
        if let Some(e) = err {
            return Err(GatewayError::Internal(format!("SignCancelOrder error: {e}")));
        }
        let tx_info = tx_info.ok_or_else(|| {
            GatewayError::Internal("SignCancelOrder returned null tx_info".to_string())
        })?;
        Ok(SignedLighterTx {
            tx_type: if resp.tx_type != 0 {
                resp.tx_type
            } else {
                LIGHTER_TX_TYPE_CANCEL_ORDER
            },
            tx_info,
            tx_hash,
        })
    } else {
        if let Ok(switch) = unsafe { lib.get::<FnSwitchApiKey>(b"SwitchApiKey\0") } {
            let err_ptr = unsafe { switch(api_key_idx as c_int) };
            if let Some(e) = unsafe { take_c_string(err_ptr) } {
                return Err(GatewayError::Auth(format!("SwitchApiKey error: {e}")));
            }
        }
        let func: Symbol<'_, FnSignCancelOrderV0> = unsafe { lib.get(b"SignCancelOrder\0") }
            .map_err(|e| GatewayError::Internal(format!("missing SignCancelOrder V0: {e}")))?;
        let resp = unsafe {
            func(
                req.market_index as c_int,
                req.cancel_index as c_longlong,
                req.nonce as c_longlong,
            )
        };
        let err = unsafe { take_c_string(resp.err) };
        let tx_info = unsafe { take_c_string(resp.str_ptr) };
        if let Some(e) = err {
            return Err(GatewayError::Internal(format!(
                "SignCancelOrder V0 error: {e}"
            )));
        }
        let tx_info = tx_info.ok_or_else(|| {
            GatewayError::Internal("SignCancelOrder V0 returned null tx_info".to_string())
        })?;
        Ok(SignedLighterTx {
            tx_type: LIGHTER_TX_TYPE_CANCEL_ORDER,
            tx_info,
            tx_hash: String::new(),
        })
    }
}

unsafe fn ffi_create_auth_token(
    lib: &Library,
    use_v1: bool,
    deadline_unix_secs: i64,
    api_key_idx: i32,
    account_idx: i64,
) -> Result<String, GatewayError> {
    let resp = if use_v1 {
        let func: Symbol<'_, FnCreateAuthTokenV1> = unsafe { lib.get(b"CreateAuthToken\0") }
            .map_err(|e| GatewayError::Internal(format!("missing CreateAuthToken: {e}")))?;
        unsafe {
            func(
                deadline_unix_secs as c_longlong,
                api_key_idx as c_int,
                account_idx as c_longlong,
            )
        }
    } else {
        if let Ok(switch) = unsafe { lib.get::<FnSwitchApiKey>(b"SwitchApiKey\0") } {
            let err_ptr = unsafe { switch(api_key_idx as c_int) };
            if let Some(e) = unsafe { take_c_string(err_ptr) } {
                return Err(GatewayError::Auth(format!("SwitchApiKey error: {e}")));
            }
        }
        let func: Symbol<'_, FnCreateAuthTokenV0> = unsafe { lib.get(b"CreateAuthToken\0") }
            .map_err(|e| GatewayError::Internal(format!("missing CreateAuthToken V0: {e}")))?;
        unsafe { func(deadline_unix_secs as c_longlong) }
    };

    let err = unsafe { take_c_string(resp.err) };
    let token = unsafe { take_c_string(resp.str_ptr) };
    if let Some(e) = err {
        return Err(GatewayError::Auth(format!("CreateAuthToken error: {e}")));
    }
    token.ok_or_else(|| GatewayError::Auth("CreateAuthToken returned null token".to_string()))
}

// ============================================================================
// Atomic Nonce Manager (Serialized + Commit-on-Confirm RAII Lease)
// ============================================================================

/// Serialized atomic nonce manager preventing out-of-order nonce races and leaked gaps.
///
/// Callers acquire a [`NonceBatchLease`] via [`NonceManager::acquire_batch`], sign and dispatch
/// the batch, and call [`NonceBatchLease::commit`] ONLY upon confirmed submission. Dropping an
/// uncommitted lease leaves the local nonce untouched.
pub struct NonceManager {
    next_nonce: AtomicI64,
    needs_refresh: AtomicBool,
    serial_lock: AsyncMutex<()>,
}

impl Default for NonceManager {
    fn default() -> Self {
        Self::new()
    }
}

impl NonceManager {
    pub fn new() -> Self {
        Self {
            next_nonce: AtomicI64::new(-1),
            needs_refresh: AtomicBool::new(true),
            serial_lock: AsyncMutex::new(()),
        }
    }

    pub fn with_initial(nonce: i64) -> Self {
        Self {
            next_nonce: AtomicI64::new(nonce),
            needs_refresh: AtomicBool::new(nonce < 0),
            serial_lock: AsyncMutex::new(()),
        }
    }

    /// Stores a `/api/v1/nextNonce` reading without taking the serial lock. Only for seeding a
    /// manager nothing else uses yet; a running gateway re-syncs through
    /// [`Self::reconcile_locked`] / [`Self::resync_locked`].
    pub fn sync_from_remote(&self, remote_nonce: i64) {
        self.next_nonce.store(remote_nonce, Ordering::SeqCst);
        self.needs_refresh.store(false, Ordering::SeqCst);
    }

    /// Re-syncs from the venue only while the nonce is stale. Holds the serial lock across the
    /// staleness check, the remote read and the store, so a concurrent re-sync or a batch in
    /// flight can never interleave: an older reading can never overwrite a nonce a later batch
    /// already committed. Returns the stored nonce, or `None` when it was already fresh.
    pub async fn reconcile_locked<F, Fut>(
        &self,
        fetch_remote: F,
    ) -> Result<Option<i64>, GatewayError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<i64, GatewayError>>,
    {
        let _serial = self.serial_lock.lock().await;
        if !self.needs_refresh() {
            return Ok(None);
        }
        self.store_remote(fetch_remote().await?).map(Some)
    }

    /// Re-syncs from the venue unconditionally, under the same serial lock as
    /// [`Self::reconcile_locked`].
    pub async fn resync_locked<F, Fut>(&self, fetch_remote: F) -> Result<i64, GatewayError>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<i64, GatewayError>>,
    {
        let _serial = self.serial_lock.lock().await;
        self.store_remote(fetch_remote().await?)
    }

    /// Caller holds `serial_lock`.
    fn store_remote(&self, remote_nonce: i64) -> Result<i64, GatewayError> {
        if remote_nonce < 0 {
            return Err(GatewayError::Internal(format!(
                "Lighter /api/v1/nextNonce returned negative nonce {remote_nonce}"
            )));
        }
        self.sync_from_remote(remote_nonce);
        Ok(remote_nonce)
    }

    /// Marks the nonce dirty so the next submission must resync from `/api/v1/nextNonce`.
    pub fn mark_needs_refresh(&self) {
        self.needs_refresh.store(true, Ordering::SeqCst);
    }

    #[inline]
    pub fn needs_refresh(&self) -> bool {
        self.needs_refresh.load(Ordering::SeqCst)
    }

    #[inline]
    pub fn current(&self) -> Option<i64> {
        let v = self.next_nonce.load(Ordering::SeqCst);
        if v < 0 { None } else { Some(v) }
    }

    /// Acquires exclusive serialized access to reserve `count` consecutive nonces `[base..base+count)`.
    /// Does NOT advance `next_nonce` until [`NonceBatchLease::commit`] is called.
    pub async fn acquire_batch(&self, count: usize) -> Result<NonceBatchLease<'_>, GatewayError> {
        let stale = || {
            GatewayError::Rejected(
                "Lighter nonce requires refresh via /api/v1/nextNonce".to_string(),
            )
        };
        // Checked before waiting too: a re-sync in progress holds the lock across a REST read,
        // and a stale nonce must reject at once instead of stalling the caller behind it.
        if self.needs_refresh() {
            return Err(stale());
        }
        let guard = self.serial_lock.lock().await;
        if self.needs_refresh() {
            return Err(stale());
        }
        let base = self.next_nonce.load(Ordering::SeqCst);
        if base < 0 {
            return Err(GatewayError::Rejected(
                "Lighter nonce is uninitialized; call reconcile_nonce first".to_string(),
            ));
        }
        let nonces = (0..count).map(|i| base + i as i64).collect();
        Ok(NonceBatchLease {
            manager: self,
            _guard: guard,
            base,
            nonces,
            committed: false,
        })
    }
}

pub struct NonceBatchLease<'a> {
    manager: &'a NonceManager,
    _guard: AsyncMutexGuard<'a, ()>,
    base: i64,
    nonces: Vec<i64>,
    committed: bool,
}

impl NonceBatchLease<'_> {
    #[inline]
    pub fn nonces(&self) -> &[i64] {
        &self.nonces
    }

    /// Advances the manager's local nonce atomically after confirmed batch send.
    pub fn commit(mut self) {
        if !self.committed {
            let next = self.base + self.nonces.len() as i64;
            self.manager.next_nonce.store(next, Ordering::SeqCst);
            self.committed = true;
        }
    }
}

// ============================================================================
// Monotonic Integer Token-Bucket `sendtx` Quota Limiter (fixes dabeda5 spam)
// ============================================================================

/// Exact integer-arithmetic monotonic token-bucket rate limiter protecting Lighter's `sendtx`
/// volume/request quota (preventing code `23000` throttling).
pub struct SendTxRateLimiter {
    capacity_scaled: u128,
    refill_per_sec: u128,
    state: Mutex<TokenBucketState>,
}

struct TokenBucketState {
    tokens_scaled: u128,
    last_refill_mono_ns: Option<u64>,
    blocked_until_mono_ns: u64,
}

impl SendTxRateLimiter {
    pub fn new(capacity: u32, refill_per_sec: u32) -> Result<Self, GatewayError> {
        if capacity == 0 || refill_per_sec == 0 {
            return Err(GatewayError::InvalidRequest(
                "SendTxRateLimiter capacity and refill_per_sec must be > 0".to_string(),
            ));
        }
        let capacity_scaled = (capacity as u128) * TOKEN_SCALE_NS;
        Ok(Self {
            capacity_scaled,
            refill_per_sec: refill_per_sec as u128,
            state: Mutex::new(TokenBucketState {
                tokens_scaled: capacity_scaled,
                last_refill_mono_ns: None,
                blocked_until_mono_ns: 0,
            }),
        })
    }

    /// Attempts to consume `cost` tokens at `now_mono_ns`.
    /// Returns `Ok(())` if permitted, or `Err(wait_ns)` with exact nanoseconds until retry.
    pub fn try_acquire(&self, cost: u32, now_mono_ns: u64) -> Result<(), u64> {
        if cost == 0 {
            return Ok(());
        }
        let mut st = self.state.lock();
        self.refill_locked(&mut st, now_mono_ns);

        if now_mono_ns < st.blocked_until_mono_ns {
            return Err(st.blocked_until_mono_ns - now_mono_ns);
        }

        let needed = (cost as u128) * TOKEN_SCALE_NS;
        if needed > self.capacity_scaled {
            return Err(u64::MAX);
        }

        if st.tokens_scaled >= needed {
            st.tokens_scaled -= needed;
            Ok(())
        } else {
            let deficit = needed - st.tokens_scaled;
            // Refill rate is `refill_per_sec` scaled units per nanosecond.
            let wait_ns = deficit.div_ceil(self.refill_per_sec);
            Err(wait_ns.min(u64::MAX as u128) as u64)
        }
    }

    /// Invoked upon receiving Lighter code `23000` (`"Not enough volume quota"` /
    /// `"Too Many Requests"`): empties available burst tokens and enforces a cooldown floor.
    pub fn penalize_quota(&self, cooldown_ns: u64, now_mono_ns: u64) {
        let mut st = self.state.lock();
        st.tokens_scaled = 0;
        st.last_refill_mono_ns = Some(now_mono_ns);
        let until = now_mono_ns.saturating_add(cooldown_ns);
        st.blocked_until_mono_ns = st.blocked_until_mono_ns.max(until);
    }

    /// Returns whole tokens currently available at `now_mono_ns`.
    pub fn available_tokens(&self, now_mono_ns: u64) -> u32 {
        let mut st = self.state.lock();
        self.refill_locked(&mut st, now_mono_ns);
        if now_mono_ns < st.blocked_until_mono_ns {
            return 0;
        }
        (st.tokens_scaled / TOKEN_SCALE_NS) as u32
    }

    fn refill_locked(&self, st: &mut TokenBucketState, now_mono_ns: u64) {
        match st.last_refill_mono_ns {
            None => {
                st.last_refill_mono_ns = Some(now_mono_ns);
            }
            Some(prev) if now_mono_ns > prev => {
                let elapsed_ns = (now_mono_ns - prev) as u128;
                let added = elapsed_ns.saturating_mul(self.refill_per_sec);
                st.tokens_scaled = st
                    .tokens_scaled
                    .saturating_add(added)
                    .min(self.capacity_scaled);
                st.last_refill_mono_ns = Some(now_mono_ns);
            }
            Some(_) => {}
        }
    }
}

// ============================================================================
// Typed Lighter Wire Structs & Fixed-Point Scaling
// ============================================================================

/// Lighter market ids exceed `u8`: long-tail perps such as `NET` (`14793`) and `SOXS` (`14073`)
/// and spot markets (`2048+`) all fit in `u16` (largest live id `15796` on 2026-12-10).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LighterMarketMeta {
    pub market_index: u16,
    pub price_decimals: u8,
    pub size_decimals: u8,
}

/// Scales fixed-point `1e-8` [`Price`] into Lighter integer `price * 10^price_decimals` (`u32`)
/// using pure integer `i128` math.
pub fn scale_price_from_e8(price: Price, price_decimals: u8) -> Result<u32, GatewayError> {
    if !price.is_positive() {
        return Err(GatewayError::InvalidRequest(format!(
            "Lighter order price must be positive, got {price}"
        )));
    }
    let scaled = scale_from_e8(price.raw() as i128, price_decimals)?;
    u32::try_from(scaled).map_err(|_| {
        GatewayError::InvalidRequest(format!(
            "scaled Lighter price {scaled} out of u32 range (decimals={price_decimals})"
        ))
    })
}

/// Scales fixed-point `1e-8` [`Qty`] into Lighter integer `qty * 10^size_decimals` (`i64`)
/// using pure integer `i128` math.
pub fn scale_size_from_e8(qty: Qty, size_decimals: u8) -> Result<i64, GatewayError> {
    if !qty.is_positive() {
        return Err(GatewayError::InvalidRequest(format!(
            "Lighter order qty must be positive, got {qty}"
        )));
    }
    let scaled = scale_from_e8(qty.raw() as i128, size_decimals)?;
    if scaled <= 0 || scaled > i64::MAX as i128 {
        return Err(GatewayError::InvalidRequest(format!(
            "scaled Lighter size {scaled} out of range (decimals={size_decimals})"
        )));
    }
    Ok(scaled as i64)
}

fn scale_from_e8(val_e8: i128, decimals: u8) -> Result<i128, GatewayError> {
    if decimals <= 8 {
        let shift = (8 - decimals) as u32;
        let div = 10_i128.pow(shift);
        Ok((val_e8 + div / 2) / div)
    } else {
        let shift = (decimals - 8) as u32;
        let mult = 10_i128.checked_pow(shift).ok_or_else(|| {
            GatewayError::InvalidRequest(format!("unsupported Lighter decimals={decimals}"))
        })?;
        val_e8.checked_mul(mult).ok_or_else(|| {
            GatewayError::InvalidRequest(format!("overflow scaling {val_e8} to decimals={decimals}"))
        })
    }
}

/// Exact `jsonapi/sendtxbatch` wire message where `tx_types` and `tx_infos` are JSON-encoded strings.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LighterSendTxBatchMsg {
    #[serde(rename = "type")]
    pub msg_type: String,
    pub data: LighterSendTxBatchData,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LighterSendTxBatchData {
    pub id: String,
    pub tx_types: String,
    pub tx_infos: String,
}

/// Builds a `jsonapi/sendtxbatch` message from signed transactions.
pub fn build_sendtxbatch_msg(
    req_id: String,
    txs: &[SignedLighterTx],
) -> Result<LighterSendTxBatchMsg, GatewayError> {
    if txs.is_empty() {
        return Err(GatewayError::InvalidRequest(
            "cannot build empty Lighter sendtxbatch".to_string(),
        ));
    }
    let types: Vec<u8> = txs.iter().map(|t| t.tx_type).collect();
    let infos: Vec<&str> = txs.iter().map(|t| t.tx_info.as_str()).collect();
    let tx_types = serde_json::to_string(&types)
        .map_err(|e| GatewayError::Internal(format!("encode Lighter tx_types: {e}")))?;
    let tx_infos = serde_json::to_string(&infos)
        .map_err(|e| GatewayError::Internal(format!("encode Lighter tx_infos: {e}")))?;

    Ok(LighterSendTxBatchMsg {
        msg_type: "jsonapi/sendtxbatch".to_string(),
        data: LighterSendTxBatchData {
            id: req_id,
            tx_types,
            tx_infos,
        },
    })
}

#[derive(Debug, Serialize)]
struct LighterSubscribeMsg {
    #[serde(rename = "type")]
    msg_type: &'static str,
    channel: String,
    auth: String,
}

#[derive(Debug, Serialize)]
struct LighterPingPong {
    #[serde(rename = "type")]
    msg_type: &'static str,
}

#[derive(Debug, Deserialize)]
pub struct LighterWsFrame {
    #[serde(rename = "type", default)]
    pub msg_type: Option<String>,
    #[serde(default)]
    pub id: Option<String>,
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
    #[serde(default)]
    pub error: Option<LighterWsError>,
    #[serde(default)]
    pub txs: Option<Vec<LighterAccountTx>>,
    /// `update/account_orders` payload: `{"<market_index>": [order, ...]}` (parsed separately so
    /// one malformed order is counted instead of discarding the whole frame).
    #[serde(default)]
    pub orders: Option<Box<RawValue>>,
}

/// One order from Lighter's `account_orders` channel. Amounts are decimal strings in base /
/// quote units; the channel carries no fee field (standard Lighter accounts trade fee-free).
#[derive(Debug, Clone, Deserialize)]
pub struct LighterWsOrder {
    pub order_index: i64,
    pub client_order_index: i64,
    pub market_index: u16,
    pub initial_base_amount: String,
    pub filled_base_amount: String,
    pub filled_quote_amount: String,
    pub is_ask: bool,
    pub status: String,
}

/// Maps a Lighter order status to [`OrderStatus`] (`None` for statuses outside the spec).
pub fn map_lighter_order_status(status: &str, filled_base_e8: i64) -> Option<OrderStatus> {
    match status {
        "in-progress" | "pending" | "open" => Some(if filled_base_e8 > 0 {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::New
        }),
        "filled" => Some(OrderStatus::Filled),
        "canceled-expired" => Some(OrderStatus::Expired),
        // The venue refused the order outright (it never rested).
        "canceled-post-only"
        | "canceled-reduce-only"
        | "canceled-position-not-allowed"
        | "canceled-margin-not-allowed" => Some(OrderStatus::Rejected),
        "canceled"
        | "canceled-too-much-slippage"
        | "canceled-not-enough-liquidity"
        | "canceled-self-trade"
        | "canceled-oco"
        | "canceled-child"
        | "canceled-liquidation" => Some(OrderStatus::Canceled),
        _ => None,
    }
}

/// Converts one `account_orders` entry into a cumulative [`ExecutionReport`].
pub fn lighter_order_to_report(
    order: &LighterWsOrder,
    symbol: SymbolId,
    ts_wall_ns: i64,
) -> Result<ExecutionReport, String> {
    if order.client_order_index <= 0 {
        return Err(format!(
            "order_index {} has no client_order_index; not placed by this gateway",
            order.order_index
        ));
    }
    let filled_base = parse_fixed_e8(order.filled_base_amount.as_bytes())
        .filter(|v| *v >= 0)
        .ok_or_else(|| format!("invalid filled_base_amount {:?}", order.filled_base_amount))?;
    let filled_quote = parse_fixed_e8(order.filled_quote_amount.as_bytes())
        .filter(|v| *v >= 0)
        .ok_or_else(|| format!("invalid filled_quote_amount {:?}", order.filled_quote_amount))?;
    parse_fixed_e8(order.initial_base_amount.as_bytes())
        .filter(|v| *v > 0 && *v >= filled_base)
        .ok_or_else(|| {
            format!(
                "invalid initial_base_amount {:?} (filled {:?})",
                order.initial_base_amount, order.filled_base_amount
            )
        })?;
    let status = map_lighter_order_status(&order.status, filled_base)
        .ok_or_else(|| format!("unknown order status {:?}", order.status))?;
    let avg_fill_price = if filled_base > 0 {
        let px = (filled_quote as i128) * (SCALE as i128) / (filled_base as i128);
        if px <= 0 || px > i64::MAX as i128 {
            return Err(format!(
                "filled quote {:?} / base {:?} gives invalid price",
                order.filled_quote_amount, order.filled_base_amount
            ));
        }
        Some(Price::from_raw(px as i64))
    } else {
        None
    };
    Ok(ExecutionReport {
        client_order_id: ClientOrderId(order.client_order_index as u64),
        exchange_order_id: Some(ExchangeOrderId(order.order_index.to_string())),
        venue: VenueId::Lighter,
        symbol,
        status,
        filled_qty: Qty::from_raw(filled_base),
        avg_fill_price,
        // `account_orders` has no fee field; see `LighterWsOrder`.
        fee_e8: 0,
        reject_reason: matches!(status, OrderStatus::Rejected | OrderStatus::Canceled)
            .then(|| order.status.clone()),
        ts_wall_ns,
    })
}

#[derive(Debug, Deserialize)]
pub struct LighterWsError {
    #[serde(default)]
    pub code: Option<i64>,
    #[serde(default)]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LighterAccountTx {
    #[serde(default)]
    pub hash: Option<String>,
    #[serde(default)]
    pub status: Option<i64>,
    #[serde(default)]
    pub executed_at: Option<i64>,
    #[serde(default)]
    pub event_info: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LighterTxEventInfo {
    /// Application error string (`ae` non-empty => tx-level failure requiring nonce refresh!).
    #[serde(default)]
    pub ae: Option<String>,
    /// Root exchange order index (`i`) and client order index (`u`).
    #[serde(default)]
    pub i: Option<i64>,
    #[serde(default)]
    pub u: Option<i64>,
    /// Taker order info (`to`) or maker order info (`mo`).
    #[serde(default)]
    pub to: Option<LighterOrderIndexPair>,
    #[serde(default)]
    pub mo: Option<LighterOrderIndexPair>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct LighterOrderIndexPair {
    #[serde(default)]
    pub i: Option<i64>,
    #[serde(default)]
    pub u: Option<i64>,
}

/// Parsed outcome of a Lighter `update/account_tx` record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LighterTxOutcome {
    Confirmed {
        tx_hash: String,
        exchange_order_index: Option<i64>,
        client_order_index: Option<i64>,
    },
    AppError {
        tx_hash: String,
        error: String,
    },
    Pending,
}

/// Parses an `account_tx` entry per `docs/legacy_protocol_notes.md`:
/// - `event_info.ae` non-empty -> `AppError` (caller MUST refresh nonce!)
/// - `status == 2 && executed_at > 0` -> `Confirmed`, extracting `(i, u)` from `to`/`mo`/root.
pub fn parse_account_tx_outcome(tx: &LighterAccountTx) -> LighterTxOutcome {
    let hash = tx.hash.clone().unwrap_or_default();
    let parsed_info = tx
        .event_info
        .as_deref()
        .filter(|s| !s.is_empty())
        .and_then(|s| serde_json::from_str::<LighterTxEventInfo>(s).ok());

    if let Some(ref info) = parsed_info
        && let Some(ref ae) = info.ae
        && !ae.is_empty()
    {
        return LighterTxOutcome::AppError {
            tx_hash: hash,
            error: ae.clone(),
        };
    }

    if tx.status == Some(2) && tx.executed_at.unwrap_or(0) > 0 {
        let (exchange_order_index, client_order_index) = parsed_info
            .as_ref()
            .map(|info| {
                let order_idx = info
                    .to
                    .as_ref()
                    .and_then(|o| o.i)
                    .or_else(|| info.mo.as_ref().and_then(|o| o.i))
                    .or(info.i);
                let client_idx = info
                    .to
                    .as_ref()
                    .and_then(|o| o.u)
                    .or_else(|| info.mo.as_ref().and_then(|o| o.u))
                    .or(info.u);
                (order_idx, client_idx)
            })
            .unwrap_or((None, None));
        return LighterTxOutcome::Confirmed {
            tx_hash: hash,
            exchange_order_index,
            client_order_index,
        };
    }

    LighterTxOutcome::Pending
}

/// Returns `true` if an error payload indicates Lighter nonce desync.
pub fn is_lighter_nonce_error(msg: &str) -> bool {
    let lower = msg.to_ascii_lowercase();
    lower.contains("invalid nonce") || lower.contains("nonce is not increasing")
}

/// Returns `true` if a code/message indicates Lighter code `23000` volume/rate quota throttling.
pub fn is_lighter_quota_error(code: Option<i64>, msg: &str) -> bool {
    if code == Some(LIGHTER_RATE_LIMIT_CODE) {
        return true;
    }
    let lower = msg.to_ascii_lowercase();
    lower.contains("23000")
        || lower.contains("not enough volume quota")
        || lower.contains("too many requests")
}

// ============================================================================
// REST Reconciliation Response Structs
// ============================================================================

#[derive(Debug, Deserialize)]
struct LighterNextNonceResp {
    nonce: i64,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct LighterActiveOrder {
    pub order_index: i64,
    #[serde(default)]
    pub client_order_index: i64,
    pub market_index: u16,
    #[serde(default)]
    pub price: String,
    #[serde(default)]
    pub remaining_base_amount: String,
    #[serde(default)]
    pub is_ask: bool,
}

#[derive(Debug, Deserialize)]
struct LighterActiveOrdersResp {
    #[serde(default)]
    orders: Vec<LighterActiveOrder>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct LighterAccountPosition {
    pub market_id: u16,
    #[serde(default)]
    pub symbol: String,
    #[serde(default)]
    pub position: String,
    #[serde(default)]
    pub sign: i8,
    #[serde(default)]
    pub avg_entry_price: String,
    #[serde(default)]
    pub unrealized_pnl: String,
    #[serde(default)]
    pub realized_pnl: String,
}

#[derive(Debug, Deserialize)]
struct LighterAccountResp {
    #[serde(default)]
    accounts: Vec<LighterAccountEntry>,
}

#[derive(Debug, Deserialize)]
struct LighterAccountEntry {
    #[serde(default)]
    positions: Vec<LighterAccountPosition>,
    /// Total account value: collateral + unrealized PnL, a USDC decimal string.
    #[serde(default)]
    total_asset_value: Option<String>,
}

#[derive(Debug, Deserialize)]
struct LighterOrderBookDetailsResp {
    #[serde(default)]
    order_book_details: Vec<LighterOrderBookDetailRaw>,
}

#[derive(Debug, Deserialize)]
struct LighterOrderBookDetailRaw {
    market_id: u16,
    #[serde(default)]
    symbol: String,
    price_decimals: u8,
    size_decimals: u8,
}

// ============================================================================
// LighterExecutionGateway
// ============================================================================

#[derive(Debug, Clone)]
pub struct LighterConfig {
    pub rest_base_url: String,
    pub ws_url: String,
    pub chain_id: i32,
    pub account_index: i64,
    /// API key that signs maker (`PostOnly` / `Gtc`) orders, cancels, `cancel_all` and auth tokens.
    pub api_key_index: i32,
    /// Optional dedicated API key for `Ioc` taker orders. Lighter queues a key's transactions in
    /// order, so a `140 ms` taker order delays every `0 ms` maker/cancel transaction behind it on
    /// the same key; a separate taker key keeps cancels fast. Requires a taker signer.
    pub taker_api_key_index: Option<i32>,
    pub sendtx_burst_capacity: u32,
    pub sendtx_refill_per_sec: u32,
    pub quota_penalty_cooldown: Duration,
    pub http_timeout: Duration,
    pub connect_timeout: Duration,
    pub ws_request_timeout: Duration,
    pub max_idempotent_retries: u32,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
    /// Re-subscribe private channels with a fresh auth token this often (must be < 600s TTL).
    pub auth_refresh_interval: Duration,
    /// First WS reconnect delay (doubles per failed attempt, +/-25% jitter).
    pub reconnect_base_delay: Duration,
    /// Cap on the WS reconnect delay.
    pub reconnect_max_delay: Duration,
}

impl Default for LighterConfig {
    fn default() -> Self {
        Self {
            rest_base_url: LIGHTER_DEFAULT_REST_BASE.to_string(),
            ws_url: LIGHTER_DEFAULT_WS_URL.to_string(),
            chain_id: LIGHTER_MAINNET_CHAIN_ID,
            account_index: 0,
            api_key_index: 0,
            taker_api_key_index: None,
            sendtx_burst_capacity: 10,
            sendtx_refill_per_sec: 5,
            quota_penalty_cooldown: Duration::from_secs(2),
            http_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ws_request_timeout: Duration::from_secs(5),
            max_idempotent_retries: 3,
            retry_base_delay: Duration::from_millis(150),
            retry_max_delay: Duration::from_secs(2),
            auth_refresh_interval: LIGHTER_DEFAULT_AUTH_REFRESH,
            reconnect_base_delay: Duration::from_millis(250),
            reconnect_max_delay: Duration::from_secs(30),
        }
    }
}

impl LighterConfig {
    pub fn validate(&self) -> Result<(), GatewayError> {
        if self.rest_base_url.trim().is_empty() || self.ws_url.trim().is_empty() {
            return Err(GatewayError::InvalidRequest(
                "Lighter REST and WS URLs must be non-empty".to_string(),
            ));
        }
        if self.taker_api_key_index == Some(self.api_key_index) {
            return Err(GatewayError::InvalidRequest(format!(
                "Lighter taker_api_key_index must differ from api_key_index ({}); a shared key queues cancels behind taker orders",
                self.api_key_index
            )));
        }
        if self.sendtx_burst_capacity == 0 || self.sendtx_refill_per_sec == 0 {
            return Err(GatewayError::InvalidRequest(
                "Lighter sendtx rate limiter capacity and refill rate must be > 0".to_string(),
            ));
        }
        if self.http_timeout.is_zero()
            || self.connect_timeout.is_zero()
            || self.ws_request_timeout.is_zero()
        {
            return Err(GatewayError::InvalidRequest(
                "Lighter timeouts must be > 0".to_string(),
            ));
        }
        if self.auth_refresh_interval.is_zero()
            || self.auth_refresh_interval.as_secs() as i64 >= LIGHTER_AUTH_TOKEN_TTL_SECS
        {
            return Err(GatewayError::InvalidRequest(format!(
                "Lighter auth_refresh_interval must be in (0, {LIGHTER_AUTH_TOKEN_TTL_SECS}s)"
            )));
        }
        if self.reconnect_base_delay.is_zero()
            || self.reconnect_max_delay < self.reconnect_base_delay
        {
            return Err(GatewayError::InvalidRequest(
                "Lighter reconnect delays must satisfy 0 < base <= max".to_string(),
            ));
        }
        Ok(())
    }
}

struct PendingBatchMeta {
    reply: oneshot::Sender<Result<(), GatewayError>>,
    /// Nonce sequence of the key that signed the batch (a nonce error marks only it stale).
    nonce: Arc<NonceManager>,
}

/// What a signed transaction awaiting its `account_tx` outcome does to its order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LighterTxKind {
    CreateOrder,
    CancelOrder,
}

/// A sent transaction awaiting its `account_tx` outcome.
#[derive(Clone)]
struct PendingTx {
    cid: ClientOrderId,
    symbol: SymbolId,
    kind: LighterTxKind,
    /// Nonce sequence of the key that signed the transaction.
    nonce: Arc<NonceManager>,
}

/// One API key the gateway signs with and its independent nonce sequence.
#[derive(Clone)]
struct KeyLane {
    api_key_index: i32,
    signer: Arc<dyn LighterSigner>,
    nonce: Arc<NonceManager>,
}

impl KeyLane {
    fn new(api_key_index: i32, signer: Arc<dyn LighterSigner>) -> Self {
        Self {
            api_key_index,
            signer,
            nonce: Arc::new(NonceManager::new()),
        }
    }
}

/// The maker/cancel key and the optional dedicated taker key (see
/// [`LighterConfig::taker_api_key_index`]).
#[derive(Clone)]
struct KeyLanes {
    maker: KeyLane,
    taker: Option<KeyLane>,
}

impl KeyLanes {
    fn iter(&self) -> impl Iterator<Item = &KeyLane> {
        std::iter::once(&self.maker).chain(self.taker.as_ref())
    }

    fn mark_all_needs_refresh(&self) {
        for lane in self.iter() {
            lane.nonce.mark_needs_refresh();
        }
    }
}

#[derive(Default)]
struct LighterSharedState {
    outbound_tx: Option<mpsc::Sender<String>>,
    pending_batches: HashMap<String, PendingBatchMeta>,
    pending_tx_hashes: HashMap<String, PendingTx>,
    order_index_by_cid: HashMap<ClientOrderId, (i64, u64)>,
    order_index_fifo: VecDeque<(ClientOrderId, u64)>,
    order_index_seq: u64,
    /// Last `(status, filled_base_e8)` reported per order, so repeated `account_orders`
    /// snapshots (every subscribe / auth refresh) do not re-emit unchanged reports.
    last_order_state: HashMap<ClientOrderId, (OrderStatus, i64)>,
    markets: HashMap<SymbolId, LighterMarketMeta>,
    reports: VecDeque<ExecutionReport>,
    order_parse_errors: u64,
    failed_cancel_txs: u64,
    dropped_reports: u64,
    ws_reconnects: u64,
    auth_refreshes: u64,
    supervisor_running: bool,
}

/// Asynchronous zkLighter DEX execution gateway.
///
/// `PostOnly` / `Gtc` orders, cancels and `cancel_all` are signed with the maker key
/// ([`LighterConfig::api_key_index`]). `Ioc` orders use the dedicated taker key when one is
/// configured ([`LighterConfig::taker_api_key_index`]); each key has its own nonce sequence.
pub struct LighterExecutionGateway {
    config: LighterConfig,
    lanes: KeyLanes,
    clock: MonotonicClock,
    http: reqwest::Client,
    rate_limiter: Arc<SendTxRateLimiter>,
    batch_seq: AtomicU64,
    /// `Ioc` orders signed with the maker key because no taker key is configured.
    single_key_taker_orders: AtomicU64,
    state: Arc<Mutex<LighterSharedState>>,
    /// Dropping the gateway drops this sender, which stops the WS supervisor.
    shutdown_tx: watch::Sender<()>,
}

/// Everything a (re)connection of the Lighter WebSocket needs, shareable with background tasks.
#[derive(Clone)]
struct LighterWsSession {
    config: LighterConfig,
    lanes: KeyLanes,
    clock: MonotonicClock,
    rate_limiter: Arc<SendTxRateLimiter>,
    state: Arc<Mutex<LighterSharedState>>,
}

struct LighterWsConn {
    conn_id: u64,
    closed_rx: mpsc::Receiver<String>,
    tasks: [JoinHandle<()>; 2],
}

impl LighterWsConn {
    fn abort(&self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

impl LighterExecutionGateway {
    /// Builds the gateway. `taker_signer` must be given exactly when
    /// [`LighterConfig::taker_api_key_index`] is set, and must sign with that key.
    pub fn new(
        config: LighterConfig,
        signer: Arc<dyn LighterSigner>,
        taker_signer: Option<Arc<dyn LighterSigner>>,
        clock: MonotonicClock,
    ) -> Result<Self, GatewayError> {
        config.validate()?;
        let taker = match (config.taker_api_key_index, taker_signer) {
            (Some(index), Some(taker_signer)) => Some(KeyLane::new(index, taker_signer)),
            (None, None) => None,
            (Some(index), None) => {
                return Err(GatewayError::InvalidRequest(format!(
                    "Lighter taker_api_key_index {index} is configured without a taker signer"
                )));
            }
            (None, Some(_)) => {
                return Err(GatewayError::InvalidRequest(
                    "Lighter taker signer given without taker_api_key_index".to_string(),
                ));
            }
        };
        let lanes = KeyLanes {
            maker: KeyLane::new(config.api_key_index, signer),
            taker,
        };
        let rate_limiter = Arc::new(SendTxRateLimiter::new(
            config.sendtx_burst_capacity,
            config.sendtx_refill_per_sec,
        )?);
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.http_timeout)
            .build()
            .map_err(|e| GatewayError::Internal(format!("build Lighter HTTP client: {e}")))?;

        let (shutdown_tx, _) = watch::channel(());
        Ok(Self {
            config,
            lanes,
            clock,
            http,
            rate_limiter,
            batch_seq: AtomicU64::new(1),
            single_key_taker_orders: AtomicU64::new(0),
            state: Arc::new(Mutex::new(LighterSharedState {
                reports: VecDeque::with_capacity(256),
                ..LighterSharedState::default()
            })),
            shutdown_tx,
        })
    }

    /// Registers `(market_index, price_decimals, size_decimals)` for a `SymbolId`.
    pub fn register_market(&self, symbol: SymbolId, meta: LighterMarketMeta) {
        self.state.lock().markets.insert(symbol, meta);
    }

    /// Nonce sequence of the maker/cancel key.
    pub fn nonce_manager(&self) -> Arc<NonceManager> {
        Arc::clone(&self.lanes.maker.nonce)
    }

    /// Nonce sequence of the dedicated taker key, if one is configured.
    pub fn taker_nonce_manager(&self) -> Option<Arc<NonceManager>> {
        self.lanes
            .taker
            .as_ref()
            .map(|lane| Arc::clone(&lane.nonce))
    }

    /// `Ioc` orders that had to be signed with the maker key because no taker key is configured
    /// (each one can delay the maker key's cancels).
    pub fn single_key_taker_orders(&self) -> u64 {
        self.single_key_taker_orders.load(Ordering::Relaxed)
    }

    pub fn rate_limiter(&self) -> Arc<SendTxRateLimiter> {
        Arc::clone(&self.rate_limiter)
    }

    pub fn tracked_order_index_count(&self) -> usize {
        self.state.lock().order_index_by_cid.len()
    }

    pub fn pending_tx_hash_count(&self) -> usize {
        self.state.lock().pending_tx_hashes.len()
    }

    /// `account_orders` entries dropped because they did not match the documented schema.
    /// Cancel transactions that failed on-chain (`account_tx` app error): their orders may still
    /// be resting and stay cancellable.
    pub fn failed_cancel_txs(&self) -> u64 {
        self.state.lock().failed_cancel_txs
    }

    /// Execution reports dropped (oldest first) because nobody drained `poll_reports()`.
    pub fn dropped_reports(&self) -> u64 {
        self.state.lock().dropped_reports
    }

    pub fn order_parse_errors(&self) -> u64 {
        self.state.lock().order_parse_errors
    }

    /// Successful WS reconnections (each one triggers a nonce refresh and a fresh order snapshot).
    pub fn ws_reconnects(&self) -> u64 {
        self.state.lock().ws_reconnects
    }

    /// Private-channel re-subscriptions with a renewed auth token.
    pub fn auth_refreshes(&self) -> u64 {
        self.state.lock().auth_refreshes
    }

    fn ws_session(&self) -> LighterWsSession {
        LighterWsSession {
            config: self.config.clone(),
            lanes: self.lanes.clone(),
            clock: self.clock,
            rate_limiter: Arc::clone(&self.rate_limiter),
            state: Arc::clone(&self.state),
        }
    }

    fn next_batch_id(&self) -> String {
        let seq = self.batch_seq.fetch_add(1, Ordering::Relaxed);
        format!("txb-{seq}")
    }

    /// Connects the Lighter WebSocket stream, awaits the initial greeting frame (5s timeout),
    /// subscribes to `account_tx` and `account_orders` for all registered markets, and spawns
    /// background reader/heartbeat tasks. The initial connection fails loudly to the caller;
    /// afterwards a supervisor re-subscribes with a fresh auth token every
    /// `auth_refresh_interval` and reconnects with capped exponential backoff + jitter.
    pub async fn connect(&self) -> Result<(), GatewayError> {
        {
            let mut st = self.state.lock();
            if st.supervisor_running {
                return Err(GatewayError::InvalidRequest(
                    "Lighter WS is already connected and supervised".to_string(),
                ));
            }
            st.supervisor_running = true;
        }
        let session = self.ws_session();
        let conn = match session.establish(1).await {
            Ok(conn) => conn,
            Err(err) => {
                self.state.lock().supervisor_running = false;
                return Err(err);
            }
        };
        tokio::spawn(supervise_lighter_ws(
            session,
            conn,
            self.shutdown_tx.subscribe(),
        ));
        Ok(())
    }

    fn handle_ws_frame(
        state: &Mutex<LighterSharedState>,
        lanes: &KeyLanes,
        rate_limiter: &SendTxRateLimiter,
        now_mono_ns: u64,
        quota_cooldown_ns: u64,
        frame: LighterWsFrame,
    ) {
        // Resolve batch send responses by `id`.
        if let Some(req_id) = frame.id.as_deref() {
            let pending = state.lock().pending_batches.remove(req_id);
            if let Some(meta) = pending {
                let err_code = frame.error.as_ref().and_then(|e| e.code).or(frame.code);
                let err_msg = frame
                    .error
                    .as_ref()
                    .and_then(|e| e.message.as_deref())
                    .or(frame.message.as_deref())
                    .unwrap_or("");

                if is_lighter_quota_error(err_code, err_msg) {
                    rate_limiter.penalize_quota(quota_cooldown_ns, now_mono_ns);
                    let _ = meta.reply.send(Err(GatewayError::RateLimited(format!(
                        "Lighter quota/rate limit (code={err_code:?}): {err_msg}"
                    ))));
                    return;
                }
                if is_lighter_nonce_error(err_msg) {
                    meta.nonce.mark_needs_refresh();
                    let _ = meta.reply.send(Err(GatewayError::Rejected(format!(
                        "Lighter nonce error: {err_msg}"
                    ))));
                    return;
                }
                if frame.error.is_some()
                    || (err_code.is_some() && err_code != Some(200) && err_code != Some(0))
                {
                    let _ = meta.reply.send(Err(GatewayError::Rejected(format!(
                        "Lighter sendtxbatch rejected (code={err_code:?}): {err_msg}"
                    ))));
                    return;
                }
                let _ = meta.reply.send(Ok(()));
                return;
            }
        }

        // Process `update/account_tx` execution confirmations & app-level errors.
        if frame.msg_type.as_deref() == Some("update/account_tx")
            && let Some(txs) = frame.txs
        {
            let wall_ns = unix_timestamp_ns();
            let mut st = state.lock();
            for tx in txs {
                match parse_account_tx_outcome(&tx) {
                    LighterTxOutcome::Confirmed {
                        tx_hash,
                        exchange_order_index,
                        client_order_index,
                    } => {
                        let mapped = st.pending_tx_hashes.remove(&tx_hash);
                        if let Some(PendingTx {
                            kind: LighterTxKind::CancelOrder,
                            cid,
                            ..
                        }) = &mapped
                        {
                            // The terminal `canceled` status arrives on `account_orders`.
                            debug!(venue = "lighter", client_order_id = %cid, tx_hash = %tx_hash, "Lighter cancel tx executed");
                            continue;
                        }
                        let cid = mapped
                            .as_ref()
                            .map(|p| p.cid)
                            .or_else(|| client_order_index.map(|u| ClientOrderId(u as u64)));
                        if let (Some(c), Some(oi)) = (cid, exchange_order_index) {
                            insert_order_index(&mut st, c, oi);
                        }
                        if let Some(PendingTx {
                            cid: c,
                            symbol: sym,
                            ..
                        }) = mapped
                        {
                            push_report(
                                &mut st,
                                ExecutionReport {
                                    client_order_id: c,
                                    exchange_order_id: exchange_order_index
                                        .map(|i| ExchangeOrderId(i.to_string())),
                                    venue: VenueId::Lighter,
                                    symbol: sym,
                                    status: OrderStatus::New,
                                    filled_qty: Qty::ZERO,
                                    avg_fill_price: None,
                                    fee_e8: 0,
                                    reject_reason: None,
                                    ts_wall_ns: wall_ns,
                                },
                            );
                        }
                    }
                    LighterTxOutcome::AppError { tx_hash, error } => {
                        if is_lighter_quota_error(None, &error) {
                            rate_limiter.penalize_quota(quota_cooldown_ns, now_mono_ns);
                        }
                        let mapped = st.pending_tx_hashes.remove(&tx_hash);
                        // A failed tx leaves its key's nonce state unknown; a tx this gateway
                        // cannot attribute (sent before a reconnect) may belong to either key.
                        match &mapped {
                            Some(pending) => pending.nonce.mark_needs_refresh(),
                            None => lanes.mark_all_needs_refresh(),
                        }
                        if let Some(PendingTx {
                            kind: LighterTxKind::CancelOrder,
                            cid,
                            ..
                        }) = mapped
                        {
                            // A failed cancel leaves the order resting: never report it terminal
                            // (that would release its exposure and forget its order index).
                            st.failed_cancel_txs = st.failed_cancel_txs.saturating_add(1);
                            error!(
                                venue = "lighter",
                                client_order_id = %cid,
                                tx_hash = %tx_hash,
                                error = %error,
                                failed_cancel_txs = st.failed_cancel_txs,
                                "Lighter cancel tx FAILED on-chain; the order may still be resting"
                            );
                            continue;
                        }
                        if let Some(PendingTx {
                            cid, symbol: sym, ..
                        }) = mapped
                        {
                            push_report(
                                &mut st,
                                ExecutionReport {
                                    client_order_id: cid,
                                    exchange_order_id: None,
                                    venue: VenueId::Lighter,
                                    symbol: sym,
                                    status: OrderStatus::Rejected,
                                    filled_qty: Qty::ZERO,
                                    avg_fill_price: None,
                                    fee_e8: 0,
                                    reject_reason: Some(error),
                                    ts_wall_ns: wall_ns,
                                },
                            );
                        }
                    }
                    LighterTxOutcome::Pending => {}
                }
            }
        }

        // Process `account_orders` snapshots/updates into cumulative fill/status reports.
        if matches!(
            frame.msg_type.as_deref(),
            Some("update/account_orders" | "subscribed/account_orders")
        ) && let Some(raw_orders) = frame.orders.as_deref()
        {
            apply_account_orders(state, raw_orders.get());
        }
    }

    async fn send_tx_batch_ws(
        &self,
        lane: &KeyLane,
        batch_id: String,
        msg: &LighterSendTxBatchMsg,
        tx_tracking: &[(String, PendingTx)],
    ) -> Result<(), GatewayError> {
        let wire = serde_json::to_string(msg)
            .map_err(|e| GatewayError::Internal(format!("serialize Lighter sendtxbatch: {e}")))?;

        let (reply_tx, reply_rx) = oneshot::channel();
        let outbound = {
            let mut st = self.state.lock();
            // Nothing was sent: a definitive rejection (`Connection` would read as an unknown
            // outcome and keep the order's exposure reserved).
            let Some(tx) = st.outbound_tx.clone() else {
                return Err(GatewayError::Rejected(
                    "Lighter WS is not connected; batch not sent".to_string(),
                ));
            };
            st.pending_batches.insert(
                batch_id.clone(),
                PendingBatchMeta {
                    reply: reply_tx,
                    nonce: Arc::clone(&lane.nonce),
                },
            );
            for (hash, pending) in tx_tracking {
                if !hash.is_empty() {
                    st.pending_tx_hashes.insert(hash.clone(), pending.clone());
                }
            }
            tx
        };

        if let Err(err) = outbound.send(wire).await {
            let mut st = self.state.lock();
            st.pending_batches.remove(&batch_id);
            for (hash, _) in tx_tracking {
                if !hash.is_empty() {
                    st.pending_tx_hashes.remove(hash);
                }
            }
            return Err(GatewayError::Rejected(format!(
                "failed to enqueue Lighter sendtxbatch {batch_id} (not sent): {err}"
            )));
        }

        match tokio::time::timeout(self.config.ws_request_timeout, reply_rx).await {
            Ok(Ok(res)) => {
                if res.is_err() {
                    let mut st = self.state.lock();
                    for (hash, _) in tx_tracking {
                        if !hash.is_empty() {
                            st.pending_tx_hashes.remove(hash);
                        }
                    }
                }
                res
            }
            Ok(Err(_)) => {
                {
                    let mut st = self.state.lock();
                    st.pending_batches.remove(&batch_id);
                    for (hash, _) in tx_tracking {
                        if !hash.is_empty() {
                            st.pending_tx_hashes.remove(hash);
                        }
                    }
                }
                lane.nonce.mark_needs_refresh();
                Err(GatewayError::Connection(format!(
                    "Lighter WS closed awaiting batch {batch_id}"
                )))
            }
            Err(_) => {
                {
                    let mut st = self.state.lock();
                    st.pending_batches.remove(&batch_id);
                    for (hash, _) in tx_tracking {
                        if !hash.is_empty() {
                            st.pending_tx_hashes.remove(hash);
                        }
                    }
                }
                lane.nonce.mark_needs_refresh();
                Err(GatewayError::Timeout(format!(
                    "Lighter sendtxbatch {batch_id} timed out after {:?}",
                    self.config.ws_request_timeout
                )))
            }
        }
    }

    // ========================================================================
    // REST Nonce, Market & Position Reconciliation (Bounded Jittered Retry)
    // ========================================================================

    /// Queries `/api/v1/nextNonce` for the maker key with bounded jittered retries.
    pub async fn fetch_next_nonce(&self) -> Result<i64, GatewayError> {
        self.fetch_next_nonce_for(self.lanes.maker.api_key_index)
            .await
    }

    async fn fetch_next_nonce_for(&self, api_key_index: i32) -> Result<i64, GatewayError> {
        let path = format!(
            "/api/v1/nextNonce?account_index={}&api_key_index={api_key_index}",
            self.config.account_index
        );
        let resp: LighterNextNonceResp = self.rest_get_idempotent(&path, None).await?;
        Ok(resp.nonce)
    }

    /// Fetches the maker key's `/api/v1/nextNonce` and synchronizes its [`NonceManager`]
    /// (serialized with its batches and other re-syncs).
    pub async fn reconcile_nonce(&self) -> Result<i64, GatewayError> {
        self.lanes
            .maker
            .nonce
            .resync_locked(|| self.fetch_next_nonce())
            .await
    }

    /// Re-syncs every key whose nonce is uninitialized or stale (startup, after a WS reconnect,
    /// a timed-out batch or a failed tx) from `/api/v1/nextNonce`. Returns how many keys it
    /// re-synced; until then their submits are rejected. Safe to run beside the kill-switch
    /// `cancel_all`: each key's check, read and store hold that key's serial lock.
    pub async fn reconcile_stale_nonces(&self) -> Result<usize, GatewayError> {
        let mut resynced = 0;
        for lane in self.lanes.iter() {
            let reconciled = lane
                .nonce
                .reconcile_locked(|| self.fetch_next_nonce_for(lane.api_key_index))
                .await?;
            if let Some(nonce) = reconciled {
                info!(
                    venue = "lighter",
                    api_key_index = lane.api_key_index,
                    nonce,
                    "re-synced Lighter API key nonce"
                );
                resynced += 1;
            }
        }
        Ok(resynced)
    }

    /// Fetches active orders via `/api/v1/accountActiveOrders` (authenticated via `CreateAuthToken`).
    pub async fn reconcile_active_orders(
        &self,
        market_id: u16,
    ) -> Result<Vec<LighterActiveOrder>, GatewayError> {
        let auth = self.rest_auth_token().await?;
        let path = format!(
            "/api/v1/accountActiveOrders?account_index={}&market_id={market_id}",
            self.config.account_index
        );
        let resp: LighterActiveOrdersResp = self.rest_get_idempotent(&path, Some(&auth)).await?;
        {
            let mut st = self.state.lock();
            for ord in &resp.orders {
                if ord.client_order_index > 0 {
                    insert_order_index(
                        &mut st,
                        ClientOrderId(ord.client_order_index as u64),
                        ord.order_index,
                    );
                }
            }
        }
        Ok(resp.orders)
    }

    /// Reconciles open positions via `/api/v1/account?by=index&value={account_index}`.
    pub async fn reconcile_positions(&self) -> Result<Vec<LighterAccountPosition>, GatewayError> {
        Ok(self
            .fetch_account()
            .await?
            .into_iter()
            .flat_map(|a| a.positions)
            .collect())
    }

    /// Exchange-authoritative account equity in USDC `1e-8` units: Lighter's
    /// `total_asset_value` (collateral + unrealized PnL) from `/api/v1/account`. Fails loudly
    /// when the venue does not return exactly one account with a valid value.
    pub async fn fetch_account_equity_e8(&self) -> Result<i128, GatewayError> {
        let accounts = self.fetch_account().await?;
        let [account] = accounts.as_slice() else {
            return Err(GatewayError::Internal(format!(
                "Lighter /api/v1/account returned {} accounts for account_index {}; expected exactly 1",
                accounts.len(),
                self.config.account_index
            )));
        };
        let raw = account.total_asset_value.as_deref().ok_or_else(|| {
            GatewayError::Internal(format!(
                "Lighter account {} has no total_asset_value",
                self.config.account_index
            ))
        })?;
        parse_fixed_e8(raw.as_bytes())
            .map(i128::from)
            .ok_or_else(|| {
                GatewayError::Internal(format!(
                    "Lighter account {} total_asset_value {raw:?} is not a decimal",
                    self.config.account_index
                ))
            })
    }

    async fn fetch_account(&self) -> Result<Vec<LighterAccountEntry>, GatewayError> {
        let auth = self.rest_auth_token().await?;
        let path = format!(
            "/api/v1/account?by=index&value={}",
            self.config.account_index
        );
        let resp: LighterAccountResp = self.rest_get_idempotent(&path, Some(&auth)).await?;
        Ok(resp.accounts)
    }

    /// Auth token for private REST reads, signed with the maker key (`now + 600s`).
    async fn rest_auth_token(&self) -> Result<String, GatewayError> {
        let deadline = unix_timestamp_secs() as i64 + LIGHTER_AUTH_TOKEN_TTL_SECS;
        self.lanes.maker.signer.create_auth_token(deadline).await
    }

    /// Fetches `/api/v1/orderBookDetails` returning `(symbol_name, LighterMarketMeta)` pairs.
    pub async fn fetch_market_details(&self) -> Result<Vec<(String, LighterMarketMeta)>, GatewayError> {
        let resp: LighterOrderBookDetailsResp =
            self.rest_get_idempotent("/api/v1/orderBookDetails", None).await?;
        Ok(resp
            .order_book_details
            .into_iter()
            .map(|d| {
                (
                    d.symbol,
                    LighterMarketMeta {
                        market_index: d.market_id,
                        price_decimals: d.price_decimals,
                        size_decimals: d.size_decimals,
                    },
                )
            })
            .collect())
    }

    async fn rest_get_idempotent<T: serde::de::DeserializeOwned>(
        &self,
        path_and_query: &str,
        auth_token: Option<&str>,
    ) -> Result<T, GatewayError> {
        let url = format!("{}{}", self.config.rest_base_url, path_and_query);
        let max_attempts = self.config.max_idempotent_retries.saturating_add(1);
        let mut last_err = None;

        for attempt in 0..max_attempts {
            let mut req = self.http.get(&url).header("Accept", "application/json");
            if let Some(tok) = auth_token {
                req = req.header("authorization", tok);
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return resp.json::<T>().await.map_err(|e| {
                            GatewayError::Internal(format!(
                                "decode Lighter REST response for {path_and_query}: {e}"
                            ))
                        });
                    }
                    let body = resp.text().await.unwrap_or_default();
                    let is_quota = status.as_u16() == 429 || is_lighter_quota_error(None, &body);
                    let transient = is_quota || status.is_server_error();
                    let err = if is_quota {
                        self.rate_limiter.penalize_quota(
                            self.config.quota_penalty_cooldown.as_nanos() as u64,
                            self.clock.now_mono_ns(),
                        );
                        GatewayError::RateLimited(format!(
                            "Lighter REST {path_and_query} rate limited ({status}): {body}"
                        ))
                    } else if status.as_u16() == 401 || status.as_u16() == 403 {
                        GatewayError::Auth(format!(
                            "Lighter REST {path_and_query} auth error {status}: {body}"
                        ))
                    } else {
                        GatewayError::Rejected(format!(
                            "Lighter REST {path_and_query} failed ({status}): {body}"
                        ))
                    };
                    if !transient || attempt + 1 >= max_attempts {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
                Err(e) => {
                    let err = if e.is_timeout() {
                        GatewayError::Timeout(format!(
                            "Lighter REST {path_and_query} timed out: {e}"
                        ))
                    } else {
                        GatewayError::Connection(format!(
                            "Lighter REST {path_and_query} failed: {e}"
                        ))
                    };
                    if attempt + 1 >= max_attempts {
                        return Err(err);
                    }
                    last_err = Some(err);
                }
            }

            let delay = jittered_backoff(
                self.config.retry_base_delay,
                attempt,
                self.config.retry_max_delay,
            );
            tokio::time::sleep(delay).await;
        }

        Err(last_err
            .unwrap_or_else(|| GatewayError::Internal("Lighter REST retry exhausted".into())))
    }

    /// Confirms on the venue that `market_id` has no active orders left. An accepted
    /// `sendtxbatch` only means the cancels were queued (they can still fail on-chain), so the
    /// kill-switch must not treat the market as clear before this passes; it keeps retrying.
    async fn verify_no_active_orders(&self, market_id: u16) -> Result<(), GatewayError> {
        let mut remaining = 0usize;
        for attempt in 0..LIGHTER_CANCEL_ALL_VERIFY_ATTEMPTS {
            if attempt > 0 {
                tokio::time::sleep(LIGHTER_CANCEL_ALL_VERIFY_DELAY).await;
            }
            let active = self.reconcile_active_orders(market_id).await?;
            if active.is_empty() {
                return Ok(());
            }
            remaining = active.len();
        }
        error!(
            venue = "lighter",
            market_id,
            remaining,
            "Lighter cancel_all accepted but orders are still active; reporting failure so the kill-switch retries"
        );
        Err(GatewayError::Timeout(format!(
            "Lighter cancel_all on market {market_id}: {remaining} order(s) still active after the cancels were accepted"
        )))
    }

    /// Picks the API key for an order batch: `Ioc` orders go to the dedicated taker key when one
    /// is configured, everything else to the maker key. A batch must use one key (one nonce
    /// sequence), so mixing taker and maker orders is refused when a taker key exists.
    fn lane_for_batch(&self, intents: &[OrderIntent]) -> Result<&KeyLane, GatewayError> {
        let takers = intents.iter().filter(|i| i.tif == TimeInForce::Ioc).count();
        let Some(taker) = self.lanes.taker.as_ref() else {
            if takers > 0 {
                let total = self
                    .single_key_taker_orders
                    .fetch_add(takers as u64, Ordering::Relaxed)
                    + takers as u64;
                warn!(
                    venue = "lighter",
                    api_key_index = self.lanes.maker.api_key_index,
                    ioc_orders = takers,
                    single_key_taker_orders = total,
                    "IOC order signed with the maker/cancel API key: Lighter queues it (~140 ms) ahead of later cancels on this key; configure a dedicated taker key"
                );
            }
            return Ok(&self.lanes.maker);
        };
        match takers {
            0 => Ok(&self.lanes.maker),
            n if n == intents.len() => Ok(taker),
            n => Err(GatewayError::InvalidRequest(format!(
                "Lighter batch mixes {n} IOC taker order(s) with {} maker order(s); they sign with different API keys, submit them in separate batches",
                intents.len() - n
            ))),
        }
    }

    /// Signs (with the maker key) and dispatches resolved cancel tuples in exchange-safe chunks
    /// of at most [`LIGHTER_MAX_CANCEL_BATCH_SIZE`], committing nonces per confirmed chunk.
    async fn send_resolved_cancels(
        &self,
        resolved: &[(u16, i64, ClientOrderId, SymbolId)],
    ) -> Result<(), GatewayError> {
        let lane = &self.lanes.maker;
        for chunk in resolved.chunks(LIGHTER_MAX_CANCEL_BATCH_SIZE) {
            let lease = lane.nonce.acquire_batch(chunk.len()).await?;
            let mut signed_txs = Vec::with_capacity(chunk.len());
            let mut tracking = Vec::with_capacity(chunk.len());

            for (&(market_index, cancel_index, cid, sym), &nonce) in
                chunk.iter().zip(lease.nonces().iter())
            {
                let signed = lane
                    .signer
                    .sign_cancel_order(LighterCancelOrderSignReq {
                        market_index,
                        cancel_index,
                        nonce,
                    })
                    .await?;
                tracking.push((
                    signed.tx_hash.clone(),
                    PendingTx {
                        cid,
                        symbol: sym,
                        kind: LighterTxKind::CancelOrder,
                        nonce: Arc::clone(&lane.nonce),
                    },
                ));
                signed_txs.push(signed);
            }

            let batch_id = self.next_batch_id();
            let msg = build_sendtxbatch_msg(batch_id.clone(), &signed_txs)?;
            self.send_tx_batch_ws(lane, batch_id, &msg, &tracking)
                .await?;
            lease.commit();
        }
        Ok(())
    }
}

#[async_trait]
impl ExecutionGateway for LighterExecutionGateway {
    async fn submit(&self, intents: &[OrderIntent]) -> Result<Vec<OrderAck>, GatewayError> {
        if intents.is_empty() {
            return Ok(Vec::new());
        }
        // Validate TIF and client order ids before spending rate-limit tokens or nonces.
        for intent in intents {
            let cid = intent.client_order_id.0;
            if cid == 0 || cid > i64::MAX as u64 {
                // Lighter's `client_order_index` is a positive i64: `0` means "none" (its
                // account_orders updates could never be attributed) and larger ids would wrap.
                return Err(GatewayError::InvalidRequest(format!(
                    "client_order_id {cid} is outside Lighter's client_order_index range 1..={}",
                    i64::MAX
                )));
            }
            lighter_tif_code(intent.tif).map_err(|err| {
                GatewayError::InvalidRequest(format!(
                    "client_order_id {}: {err}",
                    intent.client_order_id
                ))
            })?;
        }
        let lane = self.lane_for_batch(intents)?;

        // Enforce token-bucket `sendtx` quota BEFORE reserving nonces or signing.
        let now_mono = self.clock.now_mono_ns();
        let cost = u32::try_from(intents.len()).map_err(|_| {
            GatewayError::InvalidRequest("Lighter batch size exceeds u32".to_string())
        })?;
        if let Err(wait_ns) = self.rate_limiter.try_acquire(cost, now_mono) {
            return Err(GatewayError::RateLimited(format!(
                "Lighter sendtx token bucket exhausted for batch of {cost}; retry after {wait_ns}ns"
            )));
        }

        // Lookup market metadata before acquiring nonce lease.
        let market_metas: Vec<LighterMarketMeta> = {
            let st = self.state.lock();
            intents
                .iter()
                .map(|i| {
                    st.markets.get(&i.symbol).copied().ok_or_else(|| {
                        GatewayError::InvalidRequest(format!(
                            "missing LighterMarketMeta for {}",
                            i.symbol
                        ))
                    })
                })
                .collect::<Result<_, _>>()?
        };

        let lease = lane.nonce.acquire_batch(intents.len()).await?;
        let mut signed_txs = Vec::with_capacity(intents.len());
        let mut tracking = Vec::with_capacity(intents.len());

        for ((intent, meta), &nonce) in intents
            .iter()
            .zip(market_metas.iter())
            .zip(lease.nonces().iter())
        {
            let price_scaled = scale_price_from_e8(intent.price, meta.price_decimals)?;
            let base_amount = scale_size_from_e8(intent.qty, meta.size_decimals)?;
            let sign_req = LighterCreateOrderSignReq {
                market_index: meta.market_index,
                client_order_index: intent.client_order_id.0 as i64,
                base_amount,
                price: price_scaled,
                is_ask: intent.side == Side::Ask,
                tif: intent.tif,
                reduce_only: intent.reduce_only,
                nonce,
            };
            let signed = lane.signer.sign_create_order(sign_req).await?;
            tracking.push((
                signed.tx_hash.clone(),
                PendingTx {
                    cid: intent.client_order_id,
                    symbol: intent.symbol,
                    kind: LighterTxKind::CreateOrder,
                    nonce: Arc::clone(&lane.nonce),
                },
            ));
            signed_txs.push(signed);
        }

        let batch_id = self.next_batch_id();
        let msg = build_sendtxbatch_msg(batch_id.clone(), &signed_txs)?;
        self.send_tx_batch_ws(lane, batch_id, &msg, &tracking)
            .await?;

        // Commit local nonces ONLY after confirmed batch send.
        lease.commit();

        let ack_mono_ns = self.clock.now_mono_ns();
        let acks = intents
            .iter()
            .zip(signed_txs.iter())
            .map(|(intent, tx)| OrderAck {
                client_order_id: intent.client_order_id,
                exchange_order_id: if tx.tx_hash.is_empty() {
                    None
                } else {
                    Some(ExchangeOrderId(tx.tx_hash.clone()))
                },
                ack_mono_ns,
            })
            .collect();
        Ok(acks)
    }

    async fn cancel(&self, cancels: &[CancelRequest]) -> Result<(), GatewayError> {
        if cancels.is_empty() {
            return Ok(());
        }

        // Resolve every exchange order index first: Lighter cancels by `order_index`, which is
        // only known once `account_tx` / `account_orders` confirmed the order. Never substitute
        // the client order id (it would cancel a different order or nothing).
        let resolved: Vec<(u16, i64, ClientOrderId, SymbolId)> = {
            let st = self.state.lock();
            cancels
                .iter()
                .map(|c| {
                    let meta = st.markets.get(&c.symbol).ok_or_else(|| {
                        GatewayError::InvalidRequest(format!(
                            "missing LighterMarketMeta for {}",
                            c.symbol
                        ))
                    })?;
                    let cancel_idx = st
                        .order_index_by_cid
                        .get(&c.client_order_id)
                        .map(|&(oi, _)| oi)
                        .ok_or_else(|| {
                            GatewayError::InvalidRequest(format!(
                                "unknown Lighter order_index for client_order_id {} (not yet confirmed by account_tx/account_orders, or already terminal); retry after confirmation or use cancel_all",
                                c.client_order_id
                            ))
                        })?;
                    Ok((meta.market_index, cancel_idx, c.client_order_id, c.symbol))
                })
                .collect::<Result<_, GatewayError>>()?
        };

        let now_mono = self.clock.now_mono_ns();
        let cost = u32::try_from(cancels.len()).map_err(|_| {
            GatewayError::InvalidRequest("Lighter cancel batch exceeds u32".to_string())
        })?;
        if let Err(wait_ns) = self.rate_limiter.try_acquire(cost, now_mono) {
            return Err(GatewayError::RateLimited(format!(
                "Lighter sendtx token bucket exhausted for {cost} cancels; retry after {wait_ns}ns"
            )));
        }

        self.send_resolved_cancels(&resolved).await
    }

    async fn cancel_all(&self, _venue: VenueId, symbol: SymbolId) -> Result<(), GatewayError> {
        let market_id = {
            let st = self.state.lock();
            st.markets
                .get(&symbol)
                .map(|m| m.market_index)
                .ok_or_else(|| {
                    GatewayError::InvalidRequest(format!(
                        "missing LighterMarketMeta for {symbol}"
                    ))
                })?
        };
        let active = self.reconcile_active_orders(market_id).await?;
        if active.is_empty() {
            return Ok(());
        }
        // A dropped connection or timed-out batch leaves the nonce unknown; the kill-switch path
        // re-syncs it from REST instead of failing until someone else reconciles. Serialized with
        // any concurrent re-sync, so neither can store a reading older than these cancels.
        let maker_nonce = &self.lanes.maker.nonce;
        if let Some(nonce) = maker_nonce
            .reconcile_locked(|| self.fetch_next_nonce())
            .await?
        {
            warn!(
                venue = "lighter",
                market_id,
                nonce,
                "nonce was stale before kill-switch cancel_all; re-synced via /api/v1/nextNonce"
            );
        }
        // Emergency kill-switch cancel_all intentionally bypasses SendTxRateLimiter and chunks
        // into exchange-safe batches so risk halts always clear resting orders. Success is only
        // reported once the venue shows the market clear (see `verify_no_active_orders`).
        let resolved: Vec<(u16, i64, ClientOrderId, SymbolId)> = active
            .into_iter()
            .map(|o| {
                let cid = ClientOrderId(if o.client_order_index > 0 {
                    o.client_order_index as u64
                } else {
                    o.order_index as u64
                });
                (market_id, o.order_index, cid, symbol)
            })
            .collect();
        self.send_resolved_cancels(&resolved).await?;
        self.verify_no_active_orders(market_id).await
    }

    async fn poll_reports(&self) -> Result<Vec<ExecutionReport>, GatewayError> {
        let mut st = self.state.lock();
        Ok(st.reports.drain(..).collect())
    }
}

fn insert_order_index(state: &mut LighterSharedState, cid: ClientOrderId, order_index: i64) {
    state.order_index_seq = state.order_index_seq.wrapping_add(1);
    let seq = state.order_index_seq;
    state.order_index_by_cid.insert(cid, (order_index, seq));
    state.order_index_fifo.push_back((cid, seq));
    while state.order_index_by_cid.len() > MAX_TRACKED_ORDER_INDICES {
        if let Some((oldest_cid, oldest_seq)) = state.order_index_fifo.pop_front() {
            if state
                .order_index_by_cid
                .get(&oldest_cid)
                .is_some_and(|&(_, s)| s == oldest_seq)
            {
                state.order_index_by_cid.remove(&oldest_cid);
                state.last_order_state.remove(&oldest_cid);
            }
        } else {
            break;
        }
    }
    if state.order_index_fifo.len() > MAX_TRACKED_ORDER_INDICES * 2 {
        state.order_index_fifo.retain(|&(id, s)| {
            state
                .order_index_by_cid
                .get(&id)
                .is_some_and(|&(_, cur_s)| cur_s == s)
        });
    }
}

fn push_report(state: &mut LighterSharedState, report: ExecutionReport) {
    if report.status.is_terminal() {
        state.order_index_by_cid.remove(&report.client_order_id);
        state.last_order_state.remove(&report.client_order_id);
    }
    if state.reports.len() >= MAX_PENDING_REPORTS
        && let Some(dropped) = state.reports.pop_front()
    {
        state.dropped_reports = state.dropped_reports.saturating_add(1);
        error!(
            venue = "lighter",
            client_order_id = %dropped.client_order_id,
            status = ?dropped.status,
            dropped_reports = state.dropped_reports,
            "Lighter report queue full; dropped oldest ExecutionReport (poll_reports is not keeping up)"
        );
    }
    state.reports.push_back(report);
}

/// Parses an `account_orders` payload (`{"<market_index>": [order, ...]}`), records exchange order
/// indices for cancels, and emits a report whenever an order's status or filled amount changed.
fn apply_account_orders(state: &Mutex<LighterSharedState>, raw_orders: &str) {
    let wall_ns = unix_timestamp_ns();
    let mut st = state.lock();
    let by_market: HashMap<String, Vec<Box<RawValue>>> = match serde_json::from_str(raw_orders) {
        Ok(map) => map,
        Err(err) => {
            st.order_parse_errors = st.order_parse_errors.saturating_add(1);
            error!(
                venue = "lighter",
                error = %err,
                snippet = %truncate_for_log(raw_orders),
                parse_errors = st.order_parse_errors,
                "unparseable Lighter account_orders payload; order updates in this frame are lost"
            );
            return;
        }
    };
    for raw in by_market.values().flatten() {
        let parsed = serde_json::from_str::<LighterWsOrder>(raw.get())
            .map_err(|e| format!("schema mismatch: {e}"))
            .and_then(|order| {
                let symbol = st
                    .markets
                    .iter()
                    .find(|(_, m)| m.market_index == order.market_index)
                    .map(|(sym, _)| *sym)
                    .ok_or_else(|| format!("unregistered market_index {}", order.market_index))?;
                lighter_order_to_report(&order, symbol, wall_ns).map(|r| (order, r))
            });
        let (order, report) = match parsed {
            Ok(ok) => ok,
            Err(reason) => {
                st.order_parse_errors = st.order_parse_errors.saturating_add(1);
                error!(
                    venue = "lighter",
                    reason = %reason,
                    snippet = %truncate_for_log(raw.get()),
                    parse_errors = st.order_parse_errors,
                    "dropping invalid Lighter account_orders entry"
                );
                continue;
            }
        };
        let cid = report.client_order_id;
        let current = (report.status, report.filled_qty.raw());
        if st.last_order_state.get(&cid) == Some(&current) {
            continue;
        }
        if !report.status.is_terminal() {
            insert_order_index(&mut st, cid, order.order_index);
            st.last_order_state.insert(cid, current);
        }
        push_report(&mut st, report);
    }
}

fn truncate_for_log(text: &str) -> &str {
    let mut end = text.len().min(256);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

impl LighterWsSession {
    /// Opens one WS connection: awaits the greeting, spawns writer (+20s ping) and reader tasks,
    /// and subscribes the private channels with a fresh auth token. Aborts the tasks on failure.
    async fn establish(&self, conn_id: u64) -> Result<LighterWsConn, GatewayError> {
        let mut ws =
            connect_ws_with_timeout(&self.config.ws_url, self.config.connect_timeout).await?;

        // Wait for initial server greeting frame before subscribing (5s timeout per protocol notes).
        let greeting = tokio::time::timeout(LIGHTER_GREETING_TIMEOUT, ws.next())
            .await
            .map_err(|_| {
                GatewayError::Timeout("Lighter WS greeting frame timed out after 5s".to_string())
            })?;
        match greeting {
            Some(Ok(Message::Close(frame))) => {
                return Err(GatewayError::Connection(format!(
                    "Lighter WS closed by remote instead of greeting: {frame:?}"
                )));
            }
            Some(Ok(_)) => {}
            Some(Err(err)) => {
                return Err(GatewayError::Connection(format!(
                    "Lighter WS read error awaiting greeting: {err}"
                )));
            }
            None => {
                return Err(GatewayError::Connection(
                    "Lighter WS closed before initial greeting".to_string(),
                ));
            }
        }

        let (mut ws_write, mut ws_read) = ws.split();
        let (tx, mut rx) = mpsc::channel::<String>(WS_OUTBOUND_QUEUE_CAP);
        let (closed_tx, closed_rx) = mpsc::channel::<String>(2);

        let writer_closed = closed_tx.clone();
        let writer = tokio::spawn(async move {
            let mut ping_interval = tokio::time::interval(LIGHTER_HEARTBEAT_INTERVAL);
            ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ping_interval.tick().await;

            let reason = loop {
                tokio::select! {
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(payload) => {
                                if let Err(err) = ws_write.send(Message::Text(payload.into())).await {
                                    break format!("WS write failed: {err}");
                                }
                            }
                            None => break "outbound queue closed".to_string(),
                        }
                    }
                    _ = ping_interval.tick() => {
                        match serde_json::to_string(&LighterPingPong { msg_type: "ping" }) {
                            Ok(json) => {
                                if let Err(err) = ws_write.send(Message::Text(json.into())).await {
                                    break format!("WS ping failed: {err}");
                                }
                            }
                            Err(err) => break format!("encode Lighter ping: {err}"),
                        }
                    }
                }
            };
            let _ = writer_closed.try_send(reason);
        });

        // Reader task handling server pings, batch responses, account_tx and account_orders.
        let reader_state = Arc::clone(&self.state);
        let reader_lanes = self.lanes.clone();
        let reader_limiter = Arc::clone(&self.rate_limiter);
        let reader_clock = self.clock;
        let quota_cooldown_ns = self.config.quota_penalty_cooldown.as_nanos() as u64;
        let pong_tx = tx.clone();
        let reader = tokio::spawn(async move {
            let reason = loop {
                let Ok(next) =
                    tokio::time::timeout(LIGHTER_READ_IDLE_TIMEOUT, ws_read.next()).await
                else {
                    break format!(
                        "no frame for {LIGHTER_READ_IDLE_TIMEOUT:?}; socket is silently dead"
                    );
                };
                match next {
                    Some(Ok(Message::Text(text))) => {
                        match serde_json::from_str::<LighterWsFrame>(&text) {
                            Ok(frame) if frame.msg_type.as_deref() == Some("ping") => {
                                if let Ok(pong) =
                                    serde_json::to_string(&LighterPingPong { msg_type: "pong" })
                                {
                                    let _ = pong_tx.try_send(pong);
                                }
                            }
                            Ok(frame) => LighterExecutionGateway::handle_ws_frame(
                                &reader_state,
                                &reader_lanes,
                                &reader_limiter,
                                reader_clock.now_mono_ns(),
                                quota_cooldown_ns,
                                frame,
                            ),
                            Err(err) => {
                                debug!(error = %err, "ignoring unrecognized Lighter WS frame");
                            }
                        }
                    }
                    Some(Ok(Message::Close(frame))) => break format!("closed by remote: {frame:?}"),
                    Some(Ok(_)) => {}
                    Some(Err(err)) => break format!("WS read error: {err}"),
                    None => break "WS stream ended".to_string(),
                }
            };
            let _ = closed_tx.try_send(reason);
        });

        let conn = LighterWsConn {
            conn_id,
            closed_rx,
            tasks: [writer, reader],
        };
        match self.subscribe_private(&tx).await {
            Ok(()) => {
                // Published only now: submits/cancels never use a socket before its private
                // channels (and so its fills and order updates) are subscribed.
                self.state.lock().outbound_tx = Some(tx);
                info!(venue = "lighter", conn_id, "Lighter WS connected and subscribed");
                Ok(conn)
            }
            Err(err) => {
                conn.abort();
                self.mark_disconnected();
                Err(err)
            }
        }
    }

    /// Subscribes `account_tx` and every registered market's `account_orders` with a freshly
    /// signed auth token (`now + 600s`).
    async fn subscribe_private(&self, tx: &mpsc::Sender<String>) -> Result<(), GatewayError> {
        let deadline = unix_timestamp_secs() as i64 + LIGHTER_AUTH_TOKEN_TTL_SECS;
        let auth_token = self.lanes.maker.signer.create_auth_token(deadline).await?;
        let market_indices: Vec<u16> = self
            .state
            .lock()
            .markets
            .values()
            .map(|m| m.market_index)
            .collect();
        let account = self.config.account_index;
        let channels = std::iter::once(format!("account_tx/{account}")).chain(
            market_indices
                .into_iter()
                .map(|mid| format!("account_orders/{mid}/{account}")),
        );
        for channel in channels {
            let msg = serde_json::to_string(&LighterSubscribeMsg {
                msg_type: "subscribe",
                channel,
                auth: auth_token.clone(),
            })
            .map_err(|e| GatewayError::Internal(format!("encode Lighter subscribe: {e}")))?;
            tx.send(msg)
                .await
                .map_err(|_| GatewayError::Connection("Lighter WS closed during subscribe".into()))?;
        }
        Ok(())
    }

    /// Clears the outbound sender and fails every in-flight batch of the dead connection; nonce
    /// state is unknown afterwards, so it is marked for refresh.
    fn mark_disconnected(&self) {
        {
            let mut st = self.state.lock();
            st.outbound_tx = None;
            st.pending_batches.clear();
            st.pending_tx_hashes.clear();
        }
        self.lanes.mark_all_needs_refresh();
    }
}

/// Keeps the Lighter WS alive: renews the private subscriptions' auth token every
/// `auth_refresh_interval`, and reconnects with capped exponential backoff + jitter on drops.
async fn supervise_lighter_ws(
    session: LighterWsSession,
    mut conn: LighterWsConn,
    mut shutdown: watch::Receiver<()>,
) {
    let mut refresh = tokio::time::interval(session.config.auth_refresh_interval);
    refresh.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    refresh.tick().await; // the connection was just subscribed with a fresh token
    loop {
        let reason = tokio::select! {
            reason = conn.closed_rx.recv() => {
                reason.unwrap_or_else(|| "connection tasks ended".to_string())
            }
            _ = refresh.tick() => {
                let outbound = session.state.lock().outbound_tx.clone();
                let result = match outbound {
                    Some(tx) => session.subscribe_private(&tx).await,
                    None => Err(GatewayError::Connection("Lighter WS not connected".into())),
                };
                match result {
                    Ok(()) => {
                        let refreshes = {
                            let mut st = session.state.lock();
                            st.auth_refreshes = st.auth_refreshes.saturating_add(1);
                            st.auth_refreshes
                        };
                        debug!(venue = "lighter", conn_id = conn.conn_id, refreshes, "renewed Lighter private subscriptions");
                        continue;
                    }
                    Err(err) => format!("auth token renewal failed: {err}"),
                }
            }
            _ = shutdown.changed() => {
                conn.abort();
                session.mark_disconnected();
                session.state.lock().supervisor_running = false;
                return;
            }
        };
        conn.abort();
        session.mark_disconnected();
        error!(
            venue = "lighter",
            conn_id = conn.conn_id,
            reason = %reason,
            "Lighter WS disconnected; reconnecting (nonce marked for refresh)"
        );

        let mut attempt: u32 = 0;
        let mut conn_id = conn.conn_id;
        conn = loop {
            let delay = jittered_backoff(
                session.config.reconnect_base_delay,
                attempt,
                session.config.reconnect_max_delay,
            );
            conn_id = conn_id.saturating_add(1);
            warn!(
                venue = "lighter",
                conn_id,
                attempt = attempt + 1,
                sleep_ms = delay.as_millis() as u64,
                reason = %reason,
                "Lighter WS reconnect scheduled"
            );
            tokio::select! {
                _ = tokio::time::sleep(delay) => {}
                _ = shutdown.changed() => {
                    session.state.lock().supervisor_running = false;
                    return;
                }
            }
            match session.establish(conn_id).await {
                Ok(new_conn) => {
                    let reconnects = {
                        let mut st = session.state.lock();
                        st.ws_reconnects = st.ws_reconnects.saturating_add(1);
                        st.ws_reconnects
                    };
                    info!(venue = "lighter", conn_id, reconnects, "Lighter WS reconnected");
                    refresh.reset();
                    break new_conn;
                }
                Err(err) => {
                    error!(
                        venue = "lighter",
                        conn_id,
                        attempt = attempt + 1,
                        error = %err,
                        "Lighter WS reconnect failed"
                    );
                    attempt = attempt.saturating_add(1);
                }
            }
        };
    }
}
