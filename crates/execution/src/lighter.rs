use std::collections::{HashMap, VecDeque};
use std::ffi::{CStr, CString, c_char, c_int, c_longlong, c_void};
use std::fmt;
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
    MonotonicClock, OrderAck, OrderIntent, OrderStatus, Price, Qty, Side, SymbolId, TimeInForce,
    VenueId,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use tokio::sync::{Mutex as AsyncMutex, MutexGuard as AsyncMutexGuard, mpsc, oneshot};
use tokio_tungstenite::tungstenite::Message;
use tracing::{debug, info, warn};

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
const LIGHTER_AUTH_TOKEN_TTL_SECS: i64 = 600;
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
    pub market_index: u8,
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
    pub market_index: u8,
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

enum SignerCmd {
    CreateOrder {
        req: LighterCreateOrderSignReq,
        reply: oneshot::Sender<Result<SignedLighterTx, GatewayError>>,
    },
    CancelOrder {
        req: LighterCancelOrderSignReq,
        reply: oneshot::Sender<Result<SignedLighterTx, GatewayError>>,
    },
    AuthToken {
        deadline_unix_secs: i64,
        reply: oneshot::Sender<Result<String, GatewayError>>,
    },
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
    /// Loads the native signer shared library and initializes the cgo client on a dedicated OS
    /// thread. Fails loudly if the shared library is missing, wrong binary format, or client
    /// initialization fails.
    pub fn load(
        library_path: impl AsRef<Path>,
        base_url: String,
        api_key_hex: String,
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
    ) -> Result<Self, GatewayError> {
        let lib_path = library_path.as_ref().to_path_buf();
        validate_signer_binary_magic(&lib_path)?;
        if api_key_hex.trim().is_empty() {
            return Err(GatewayError::Auth(
                "Lighter API private key must be non-empty".to_string(),
            ));
        }

        let (cmd_tx, cmd_rx) = mpsc::channel::<SignerCmd>(FFI_QUEUE_CAP);
        let (init_tx, init_rx) = std_mpsc::sync_channel::<Result<(), GatewayError>>(1);

        std::thread::Builder::new()
            .name("lighter-ffi-signer".to_string())
            .spawn(move || {
                Self::worker_loop(
                    lib_path,
                    base_url,
                    api_key_hex,
                    chain_id,
                    api_key_index,
                    account_index,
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

        Ok(Self {
            tx: cmd_tx,
            account_index,
            api_key_index,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn worker_loop(
        lib_path: PathBuf,
        base_url: String,
        api_key_hex: String,
        chain_id: i32,
        api_key_index: i32,
        account_index: i64,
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

        let init_res = (|| -> Result<(), GatewayError> {
            let c_url = CString::new(base_url.as_str())
                .map_err(|e| GatewayError::InvalidRequest(format!("invalid base_url: {e}")))?;
            let c_key = CString::new(api_key_hex.as_str())
                .map_err(|e| GatewayError::Auth(format!("invalid api_key_hex: {e}")))?;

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
                        "Lighter CreateClient failed: {err_str}"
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
                                "Lighter CheckClient failed: {err_str}"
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
        })();

        let init_ok = init_res.is_ok();
        let _ = init_tx.send(init_res);
        if !init_ok {
            return;
        }

        // Detect V1 ABI vs legacy V0 ABI.
        let use_v1 = unsafe { lib.get::<FnSwitchApiKey>(b"SwitchApiKey\0").is_err() };

        while let Some(cmd) = cmd_rx.blocking_recv() {
            match cmd {
                SignerCmd::CreateOrder { req, reply } => {
                    let res = unsafe {
                        ffi_sign_create_order(&lib, use_v1, req, api_key_index, account_index)
                    };
                    let _ = reply.send(res);
                }
                SignerCmd::CancelOrder { req, reply } => {
                    let res = unsafe {
                        ffi_sign_cancel_order(&lib, use_v1, req, api_key_index, account_index)
                    };
                    let _ = reply.send(res);
                }
                SignerCmd::AuthToken {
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
            .send(SignerCmd::CreateOrder { req, reply })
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
            .send(SignerCmd::CancelOrder { req, reply })
            .await
            .map_err(|_| GatewayError::Internal("Lighter signer thread disconnected".into()))?;
        rx.await
            .map_err(|_| GatewayError::Internal("Lighter signer reply dropped".into()))?
    }

    async fn create_auth_token(&self, deadline_unix_secs: i64) -> Result<String, GatewayError> {
        let (reply, rx) = oneshot::channel();
        self.tx
            .send(SignerCmd::AuthToken {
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

const fn lighter_tif_code(tif: TimeInForce) -> c_int {
    match tif {
        TimeInForce::Ioc | TimeInForce::Fok => 0,
        TimeInForce::Gtc => 1,
        TimeInForce::PostOnly => 2,
    }
}

unsafe fn ffi_sign_create_order(
    lib: &Library,
    use_v1: bool,
    req: LighterCreateOrderSignReq,
    api_key_idx: i32,
    account_idx: i64,
) -> Result<SignedLighterTx, GatewayError> {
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
                lighter_tif_code(req.tif),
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
                lighter_tif_code(req.tif),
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

    /// Synchronizes local nonce from Lighter REST `/api/v1/nextNonce`.
    pub fn sync_from_remote(&self, remote_nonce: i64) {
        self.next_nonce.store(remote_nonce, Ordering::SeqCst);
        self.needs_refresh.store(false, Ordering::SeqCst);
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
        let guard = self.serial_lock.lock().await;
        if self.needs_refresh.load(Ordering::SeqCst) {
            return Err(GatewayError::Rejected(
                "Lighter nonce requires refresh via /api/v1/nextNonce".to_string(),
            ));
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LighterMarketMeta {
    pub market_index: u8,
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
    pub market_index: u8,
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
    pub market_id: u8,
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
}

#[derive(Debug, Deserialize)]
struct LighterOrderBookDetailsResp {
    #[serde(default)]
    order_book_details: Vec<LighterOrderBookDetailRaw>,
}

#[derive(Debug, Deserialize)]
struct LighterOrderBookDetailRaw {
    market_id: u8,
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
    pub api_key_index: i32,
    pub sendtx_burst_capacity: u32,
    pub sendtx_refill_per_sec: u32,
    pub quota_penalty_cooldown: Duration,
    pub http_timeout: Duration,
    pub connect_timeout: Duration,
    pub ws_request_timeout: Duration,
    pub max_idempotent_retries: u32,
    pub retry_base_delay: Duration,
    pub retry_max_delay: Duration,
}

impl Default for LighterConfig {
    fn default() -> Self {
        Self {
            rest_base_url: LIGHTER_DEFAULT_REST_BASE.to_string(),
            ws_url: LIGHTER_DEFAULT_WS_URL.to_string(),
            chain_id: LIGHTER_MAINNET_CHAIN_ID,
            account_index: 0,
            api_key_index: 0,
            sendtx_burst_capacity: 10,
            sendtx_refill_per_sec: 5,
            quota_penalty_cooldown: Duration::from_secs(2),
            http_timeout: Duration::from_secs(5),
            connect_timeout: Duration::from_secs(5),
            ws_request_timeout: Duration::from_secs(5),
            max_idempotent_retries: 3,
            retry_base_delay: Duration::from_millis(150),
            retry_max_delay: Duration::from_secs(2),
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
        Ok(())
    }
}

struct PendingBatchMeta {
    reply: oneshot::Sender<Result<(), GatewayError>>,
}

struct LighterSharedState {
    outbound_tx: Option<mpsc::Sender<String>>,
    pending_batches: HashMap<String, PendingBatchMeta>,
    pending_tx_hashes: HashMap<String, (ClientOrderId, SymbolId)>,
    order_index_by_cid: HashMap<ClientOrderId, (i64, u64)>,
    order_index_fifo: VecDeque<(ClientOrderId, u64)>,
    order_index_seq: u64,
    markets: HashMap<SymbolId, LighterMarketMeta>,
    reports: VecDeque<ExecutionReport>,
}

/// Asynchronous zkLighter DEX execution gateway.
pub struct LighterExecutionGateway {
    config: LighterConfig,
    signer: Arc<dyn LighterSigner>,
    clock: MonotonicClock,
    http: reqwest::Client,
    nonce_manager: Arc<NonceManager>,
    rate_limiter: Arc<SendTxRateLimiter>,
    batch_seq: AtomicU64,
    state: Arc<Mutex<LighterSharedState>>,
}

impl LighterExecutionGateway {
    pub fn new(
        config: LighterConfig,
        signer: Arc<dyn LighterSigner>,
        clock: MonotonicClock,
    ) -> Result<Self, GatewayError> {
        config.validate()?;
        let rate_limiter = Arc::new(SendTxRateLimiter::new(
            config.sendtx_burst_capacity,
            config.sendtx_refill_per_sec,
        )?);
        let http = reqwest::Client::builder()
            .connect_timeout(config.connect_timeout)
            .timeout(config.http_timeout)
            .build()
            .map_err(|e| GatewayError::Internal(format!("build Lighter HTTP client: {e}")))?;

        Ok(Self {
            config,
            signer,
            clock,
            http,
            nonce_manager: Arc::new(NonceManager::new()),
            rate_limiter,
            batch_seq: AtomicU64::new(1),
            state: Arc::new(Mutex::new(LighterSharedState {
                outbound_tx: None,
                pending_batches: HashMap::new(),
                pending_tx_hashes: HashMap::new(),
                order_index_by_cid: HashMap::new(),
                order_index_fifo: VecDeque::new(),
                order_index_seq: 0,
                markets: HashMap::new(),
                reports: VecDeque::with_capacity(256),
            })),
        })
    }

    /// Registers `(market_index, price_decimals, size_decimals)` for a `SymbolId`.
    pub fn register_market(&self, symbol: SymbolId, meta: LighterMarketMeta) {
        self.state.lock().markets.insert(symbol, meta);
    }

    pub fn nonce_manager(&self) -> Arc<NonceManager> {
        Arc::clone(&self.nonce_manager)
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

    fn next_batch_id(&self) -> String {
        let seq = self.batch_seq.fetch_add(1, Ordering::Relaxed);
        format!("txb-{seq}")
    }

    /// Connects the Lighter WebSocket stream, awaits the initial greeting frame (5s timeout),
    /// subscribes to `account_tx` and `account_orders` for all registered markets, and spawns
    /// background reader/heartbeat tasks.
    pub async fn connect(&self) -> Result<(), GatewayError> {
        let mut ws =
            connect_ws_with_timeout(&self.config.ws_url, self.config.connect_timeout).await?;

        // Wait for initial server greeting frame before subscribing (5s timeout per protocol notes).
        let greeting = tokio::time::timeout(LIGHTER_GREETING_TIMEOUT, ws.next())
            .await
            .map_err(|_| {
                GatewayError::Timeout("Lighter WS greeting frame timed out after 5s".to_string())
            })?;
        if greeting.is_none() {
            return Err(GatewayError::Connection(
                "Lighter WS closed before initial greeting".to_string(),
            ));
        }

        let (mut ws_write, mut ws_read) = ws.split();
        let (tx, mut rx) = mpsc::channel::<String>(WS_OUTBOUND_QUEUE_CAP);

        {
            self.state.lock().outbound_tx = Some(tx.clone());
        }

        // Writer + 20s ping heartbeat task.
        let writer_state = Arc::clone(&self.state);
        tokio::spawn(async move {
            let mut ping_interval = tokio::time::interval(LIGHTER_HEARTBEAT_INTERVAL);
            ping_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            ping_interval.tick().await;

            loop {
                tokio::select! {
                    maybe_msg = rx.recv() => {
                        match maybe_msg {
                            Some(payload) => {
                                if let Err(err) = ws_write.send(Message::Text(payload.into())).await {
                                    warn!(error = %err, "Lighter WS write failed");
                                    break;
                                }
                            }
                            None => break,
                        }
                    }
                    _ = ping_interval.tick() => {
                        let ping = LighterPingPong { msg_type: "ping" };
                        if let Ok(json) = serde_json::to_string(&ping)
                            && let Err(err) = ws_write.send(Message::Text(json.into())).await
                        {
                            warn!(error = %err, "Lighter WS ping failed");
                            break;
                        }
                    }
                }
            }
            writer_state.lock().outbound_tx = None;
        });

        // Reader task handling server pings, batch responses, and update/account_tx confirmations.
        let reader_state = Arc::clone(&self.state);
        let reader_nonce = Arc::clone(&self.nonce_manager);
        let reader_limiter = Arc::clone(&self.rate_limiter);
        let reader_clock = self.clock;
        let quota_cooldown_ns = self.config.quota_penalty_cooldown.as_nanos() as u64;
        let pong_tx = tx.clone();

        tokio::spawn(async move {
            while let Some(frame_res) = ws_read.next().await {
                match frame_res {
                    Ok(Message::Text(text)) => {
                        if let Ok(frame) = serde_json::from_str::<LighterWsFrame>(&text) {
                            if frame.msg_type.as_deref() == Some("ping") {
                                if let Ok(pong) =
                                    serde_json::to_string(&LighterPingPong { msg_type: "pong" })
                                {
                                    let _ = pong_tx.try_send(pong);
                                }
                                continue;
                            }
                            Self::handle_ws_frame(
                                &reader_state,
                                &reader_nonce,
                                &reader_limiter,
                                reader_clock.now_mono_ns(),
                                quota_cooldown_ns,
                                frame,
                            );
                        } else {
                            debug!("ignoring unrecognized Lighter WS frame");
                        }
                    }
                    Ok(Message::Close(_)) => {
                        info!("Lighter WS closed by remote");
                        break;
                    }
                    Err(err) => {
                        warn!(error = %err, "Lighter WS read error");
                        break;
                    }
                    _ => {}
                }
            }
            let mut st = reader_state.lock();
            st.outbound_tx = None;
            st.pending_batches.clear();
        });

        // Subscribe to private channels using a freshly signed auth token (now + 600s).
        let deadline = unix_timestamp_secs() as i64 + LIGHTER_AUTH_TOKEN_TTL_SECS;
        let auth_token = self.signer.create_auth_token(deadline).await?;

        let tx_sub = LighterSubscribeMsg {
            msg_type: "subscribe",
            channel: format!("account_tx/{}", self.config.account_index),
            auth: auth_token.clone(),
        };
        tx.send(serde_json::to_string(&tx_sub).map_err(|e| {
            GatewayError::Internal(format!("encode Lighter account_tx subscribe: {e}"))
        })?)
        .await
        .map_err(|_| GatewayError::Connection("Lighter WS closed during subscribe".into()))?;

        let market_indices: Vec<u8> = self
            .state
            .lock()
            .markets
            .values()
            .map(|m| m.market_index)
            .collect();
        for mid in market_indices {
            let ord_sub = LighterSubscribeMsg {
                msg_type: "subscribe",
                channel: format!("account_orders/{mid}/{}", self.config.account_index),
                auth: auth_token.clone(),
            };
            tx.send(serde_json::to_string(&ord_sub).map_err(|e| {
                GatewayError::Internal(format!("encode Lighter account_orders subscribe: {e}"))
            })?)
            .await
            .map_err(|_| GatewayError::Connection("Lighter WS closed during subscribe".into()))?;
        }

        Ok(())
    }

    fn handle_ws_frame(
        state: &Mutex<LighterSharedState>,
        nonce_manager: &NonceManager,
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
                    nonce_manager.mark_needs_refresh();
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
                        let cid = mapped
                            .map(|(c, _)| c)
                            .or_else(|| client_order_index.map(|u| ClientOrderId(u as u64)));
                        if let (Some(c), Some(oi)) = (cid, exchange_order_index) {
                            insert_order_index(&mut st, c, oi);
                        }
                        if let Some((c, sym)) = mapped {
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
                        nonce_manager.mark_needs_refresh();
                        if is_lighter_quota_error(None, &error) {
                            rate_limiter.penalize_quota(quota_cooldown_ns, now_mono_ns);
                        }
                        if let Some((cid, sym)) = st.pending_tx_hashes.remove(&tx_hash) {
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
    }

    async fn send_tx_batch_ws(
        &self,
        batch_id: String,
        msg: &LighterSendTxBatchMsg,
        tx_tracking: &[(String, ClientOrderId, SymbolId)],
    ) -> Result<(), GatewayError> {
        let wire = serde_json::to_string(msg)
            .map_err(|e| GatewayError::Internal(format!("serialize Lighter sendtxbatch: {e}")))?;

        let (reply_tx, reply_rx) = oneshot::channel();
        let outbound = {
            let mut st = self.state.lock();
            let Some(tx) = st.outbound_tx.clone() else {
                return Err(GatewayError::Connection(
                    "Lighter WS is not connected".to_string(),
                ));
            };
            st.pending_batches
                .insert(batch_id.clone(), PendingBatchMeta { reply: reply_tx });
            for (hash, cid, sym) in tx_tracking {
                if !hash.is_empty() {
                    st.pending_tx_hashes.insert(hash.clone(), (*cid, *sym));
                }
            }
            tx
        };

        if let Err(err) = outbound.send(wire).await {
            let mut st = self.state.lock();
            st.pending_batches.remove(&batch_id);
            for (hash, _, _) in tx_tracking {
                if !hash.is_empty() {
                    st.pending_tx_hashes.remove(hash);
                }
            }
            return Err(GatewayError::Connection(format!(
                "failed to enqueue Lighter sendtxbatch {batch_id}: {err}"
            )));
        }

        match tokio::time::timeout(self.config.ws_request_timeout, reply_rx).await {
            Ok(Ok(res)) => {
                if res.is_err() {
                    let mut st = self.state.lock();
                    for (hash, _, _) in tx_tracking {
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
                    for (hash, _, _) in tx_tracking {
                        if !hash.is_empty() {
                            st.pending_tx_hashes.remove(hash);
                        }
                    }
                }
                self.nonce_manager.mark_needs_refresh();
                Err(GatewayError::Connection(format!(
                    "Lighter WS closed awaiting batch {batch_id}"
                )))
            }
            Err(_) => {
                {
                    let mut st = self.state.lock();
                    st.pending_batches.remove(&batch_id);
                    for (hash, _, _) in tx_tracking {
                        if !hash.is_empty() {
                            st.pending_tx_hashes.remove(hash);
                        }
                    }
                }
                self.nonce_manager.mark_needs_refresh();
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

    /// Queries `/api/v1/nextNonce` with bounded jittered retries.
    pub async fn fetch_next_nonce(&self) -> Result<i64, GatewayError> {
        let path = format!(
            "/api/v1/nextNonce?account_index={}&api_key_index={}",
            self.config.account_index, self.config.api_key_index
        );
        let resp: LighterNextNonceResp = self.rest_get_idempotent(&path, None).await?;
        Ok(resp.nonce)
    }

    /// Fetches `/api/v1/nextNonce` and synchronizes the internal [`NonceManager`].
    pub async fn reconcile_nonce(&self) -> Result<i64, GatewayError> {
        let nonce = self.fetch_next_nonce().await?;
        self.nonce_manager.sync_from_remote(nonce);
        Ok(nonce)
    }

    /// Fetches active orders via `/api/v1/accountActiveOrders` (authenticated via `CreateAuthToken`).
    pub async fn reconcile_active_orders(
        &self,
        market_id: u8,
    ) -> Result<Vec<LighterActiveOrder>, GatewayError> {
        let deadline = unix_timestamp_secs() as i64 + LIGHTER_AUTH_TOKEN_TTL_SECS;
        let auth = self.signer.create_auth_token(deadline).await?;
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
        let deadline = unix_timestamp_secs() as i64 + LIGHTER_AUTH_TOKEN_TTL_SECS;
        let auth = self.signer.create_auth_token(deadline).await?;
        let path = format!(
            "/api/v1/account?by=index&value={}",
            self.config.account_index
        );
        let resp: LighterAccountResp = self.rest_get_idempotent(&path, Some(&auth)).await?;
        Ok(resp
            .accounts
            .into_iter()
            .flat_map(|a| a.positions)
            .collect())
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

    /// Signs and dispatches resolved cancel tuples in exchange-safe chunks of at most
    /// [`LIGHTER_MAX_CANCEL_BATCH_SIZE`], committing nonces per confirmed chunk.
    async fn send_resolved_cancels(
        &self,
        resolved: &[(u8, i64, ClientOrderId, SymbolId)],
    ) -> Result<(), GatewayError> {
        for chunk in resolved.chunks(LIGHTER_MAX_CANCEL_BATCH_SIZE) {
            let lease = self.nonce_manager.acquire_batch(chunk.len()).await?;
            let mut signed_txs = Vec::with_capacity(chunk.len());
            let mut tracking = Vec::with_capacity(chunk.len());

            for (&(market_index, cancel_index, cid, sym), &nonce) in
                chunk.iter().zip(lease.nonces().iter())
            {
                let signed = self
                    .signer
                    .sign_cancel_order(LighterCancelOrderSignReq {
                        market_index,
                        cancel_index,
                        nonce,
                    })
                    .await?;
                tracking.push((signed.tx_hash.clone(), cid, sym));
                signed_txs.push(signed);
            }

            let batch_id = self.next_batch_id();
            let msg = build_sendtxbatch_msg(batch_id.clone(), &signed_txs)?;
            self.send_tx_batch_ws(batch_id, &msg, &tracking).await?;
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

        let lease = self.nonce_manager.acquire_batch(intents.len()).await?;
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
            let signed = self.signer.sign_create_order(sign_req).await?;
            tracking.push((signed.tx_hash.clone(), intent.client_order_id, intent.symbol));
            signed_txs.push(signed);
        }

        let batch_id = self.next_batch_id();
        let msg = build_sendtxbatch_msg(batch_id.clone(), &signed_txs)?;
        self.send_tx_batch_ws(batch_id, &msg, &tracking).await?;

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

        let now_mono = self.clock.now_mono_ns();
        let cost = u32::try_from(cancels.len()).map_err(|_| {
            GatewayError::InvalidRequest("Lighter cancel batch exceeds u32".to_string())
        })?;
        if let Err(wait_ns) = self.rate_limiter.try_acquire(cost, now_mono) {
            return Err(GatewayError::RateLimited(format!(
                "Lighter sendtx token bucket exhausted for {cost} cancels; retry after {wait_ns}ns"
            )));
        }

        let resolved: Vec<(u8, i64, ClientOrderId, SymbolId)> = {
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
                        .unwrap_or(c.client_order_id.0 as i64);
                    Ok((meta.market_index, cancel_idx, c.client_order_id, c.symbol))
                })
                .collect::<Result<_, GatewayError>>()?
        };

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
        // Emergency kill-switch cancel_all intentionally bypasses SendTxRateLimiter and chunks
        // into exchange-safe batches so risk halts always clear resting orders.
        let resolved: Vec<(u8, i64, ClientOrderId, SymbolId)> = active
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
        self.send_resolved_cancels(&resolved).await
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
    }
    if state.reports.len() >= MAX_PENDING_REPORTS {
        state.reports.pop_front();
    }
    state.reports.push_back(report);
}
