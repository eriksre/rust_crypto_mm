//! Pure-Rust Hyperliquid L1 phantom-agent EIP-712 action codec & signer.
//!
//! Implements canonical MessagePack action hashing (`connectionId`), EIP-712 `Agent`
//! (`chainId = 1337`, `verifyingContract = 0x0`) typed signing via `alloy-sol-types` +
//! [`LocalEvmSigner`], and zero-`f64` fixed-point `1e-8` wire formatting for:
//! - `order` (`Alo` post-only maker, `Ioc` taker, `Gtc`)
//! - `cancel`
//! - `updateLeverage` (isolated / cross)
//! - `updateIsolatedMargin` (automated isolated margin top-up / withdrawal)

use alloy_primitives::{Address, B256, Signature, U256, keccak256};
use alloy_sol_types::{Eip712Domain, sol};
use mm_defi_core::{HyperliquidActionKind, USD_E8_SCALE, UsdE8};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::signer::{LocalEvmSigner, SignerError};

/// Hyperliquid L1 EIP-712 domain chain ID (`1337` for both mainnet and testnet L1 actions).
pub const HYPERLIQUID_L1_CHAIN_ID: u64 = 1337;

/// Base asset ID offset for Hyperliquid HIP-3 deployer perp DEXs.
pub const HIP3_ASSET_ID_BASE: u32 = 100_000;

/// Per-DEX asset ID stride for Hyperliquid HIP-3 perp DEXs.
pub const HIP3_DEX_ASSET_STRIDE: u32 = 10_000;

sol! {
    /// Hyperliquid L1 phantom agent EIP-712 struct signed under domain `"Exchange"` v1 (`chainId = 1337`).
    #[derive(Debug, PartialEq, Eq)]
    struct Agent {
        string source;
        bytes32 connectionId;
    }
}

#[derive(Debug, Error)]
pub enum HyperliquidCodecError {
    #[error("order price_e8 must be strictly positive, got {0}")]
    NonPositivePrice(i64),
    #[error("order size_e8 must be strictly positive, got {0}")]
    NonPositiveSize(i64),
    #[error("leverage must be in 1..=100, got {0}")]
    InvalidLeverage(u32),
    #[error("action batch must contain at least one item")]
    EmptyBatch,
    #[error("HIP-3 asset index out of range: perp_dex_index={perp_dex_index}, asset_index={asset_index}")]
    AssetIndexOutOfRange {
        perp_dex_index: u32,
        asset_index: u32,
    },
    #[error("updateIsolatedMargin delta must be non-zero")]
    ZeroMarginDelta,
    #[error("updateIsolatedMargin delta_usd_e8={0} overflows Hyperliquid ntli i64 (1e-6 USDC)")]
    MarginDeltaOverflow(i128),
    #[error("msgpack encoding limit exceeded: {0}")]
    MsgPackLimit(String),
    #[error("signature recovery failed: {0}")]
    RecoveryFailed(String),
    #[error("signer error: {0}")]
    Signer(#[from] SignerError),
}

/// Computes the canonical Hyperliquid HIP-3 asset ID for `perp_dex_index` (>= 1) and
/// `asset_index_in_universe` (`0..10_000`):
/// `100_000 + perp_dex_index * 10_000 + asset_index_in_universe`.
pub fn hip3_asset_id(
    perp_dex_index: u32,
    asset_index_in_universe: u32,
) -> Result<u32, HyperliquidCodecError> {
    if perp_dex_index == 0 || asset_index_in_universe >= HIP3_DEX_ASSET_STRIDE {
        return Err(HyperliquidCodecError::AssetIndexOutOfRange {
            perp_dex_index,
            asset_index: asset_index_in_universe,
        });
    }
    let dex_offset = perp_dex_index
        .checked_mul(HIP3_DEX_ASSET_STRIDE)
        .ok_or(HyperliquidCodecError::AssetIndexOutOfRange {
            perp_dex_index,
            asset_index: asset_index_in_universe,
        })?;
    HIP3_ASSET_ID_BASE
        .checked_add(dex_offset)
        .and_then(|v| v.checked_add(asset_index_in_universe))
        .ok_or(HyperliquidCodecError::AssetIndexOutOfRange {
            perp_dex_index,
            asset_index: asset_index_in_universe,
        })
}

/// Formats a strictly positive `1e-8` fixed-point integer as a normalized Hyperliquid wire
/// decimal string with **zero `f64`** and **no trailing fractional zeros or trailing dot**.
///
/// Examples:
/// - `128_65000000` -> `"128.65"`
/// - `100_00000000` -> `"100"`
/// - `5_000000` -> `"0.05"`
/// - `1` -> `"0.00000001"`
pub fn format_fixed_e8_wire(val_e8: i64) -> Result<String, HyperliquidCodecError> {
    if val_e8 <= 0 {
        return Err(HyperliquidCodecError::NonPositivePrice(val_e8));
    }
    let v = val_e8 as u64;
    let scale = USD_E8_SCALE as u64;
    let whole = v / scale;
    let frac = v % scale;
    if frac == 0 {
        return Ok(whole.to_string());
    }

    // Format 8-digit zero-padded fractional component purely in ASCII bytes.
    let mut frac_buf = [b'0'; 8];
    let mut rem = frac;
    for slot in frac_buf.iter_mut().rev() {
        *slot = b'0' + (rem % 10) as u8;
        rem /= 10;
    }
    let mut end = 8usize;
    while end > 0 && frac_buf[end - 1] == b'0' {
        end -= 1;
    }
    let frac_str = std::str::from_utf8(&frac_buf[..end]).expect("ASCII digits");
    Ok(format!("{whole}.{frac_str}"))
}

/// Converts a `UsdE8` (`1e-8`) margin delta into Hyperliquid's `ntli` (`1e-6` USDC) integer.
///
/// Rounding is conservative:
/// - Positive deltas (margin top-up) round **up** (`ceil`) so isolated margin is never under-funded.
/// - Negative deltas (margin withdrawal) round **toward zero** so excess margin is never over-withdrawn.
pub fn usd_e8_to_hl_ntli(delta_usd_e8: UsdE8) -> Result<i64, HyperliquidCodecError> {
    let raw = delta_usd_e8.0;
    if raw == 0 {
        return Err(HyperliquidCodecError::ZeroMarginDelta);
    }
    let scaled_i128 = if raw > 0 {
        raw.checked_add(99)
            .ok_or(HyperliquidCodecError::MarginDeltaOverflow(raw))?
            / 100
    } else {
        raw / 100
    };
    if scaled_i128 == 0 {
        return Err(HyperliquidCodecError::ZeroMarginDelta);
    }
    i64::try_from(scaled_i128).map_err(|_| HyperliquidCodecError::MarginDeltaOverflow(raw))
}

/// Limit order Time-In-Force supported by Hyperliquid L1 exchange actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeInForce {
    /// Add-Liquidity-Only (strict post-only passive maker).
    #[serde(rename = "Alo")]
    Alo,
    /// Immediate-Or-Cancel (taker hedge).
    #[serde(rename = "Ioc")]
    Ioc,
    /// Good-Til-Canceled.
    #[serde(rename = "Gtc")]
    Gtc,
}

impl TimeInForce {
    #[inline]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Alo => "Alo",
            Self::Ioc => "Ioc",
            Self::Gtc => "Gtc",
        }
    }
}

/// Order grouping field in Hyperliquid `order` exchange actions.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum OrderGrouping {
    #[serde(rename = "na")]
    Na,
    #[serde(rename = "normalTpsl")]
    NormalTpsl,
    #[serde(rename = "positionTpsl")]
    PositionTpsl,
}

impl OrderGrouping {
    #[inline]
    pub const fn as_wire_str(self) -> &'static str {
        match self {
            Self::Na => "na",
            Self::NormalTpsl => "normalTpsl",
            Self::PositionTpsl => "positionTpsl",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlLimitTifWire {
    pub tif: TimeInForce,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlOrderTypeWire {
    pub limit: HlLimitTifWire,
}

/// Canonical single order entry in a Hyperliquid `order` action (exact field order: `a, b, p, s, r, t, [c]`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlOrderWire {
    pub a: u32,
    pub b: bool,
    pub p: String,
    pub s: String,
    pub r: bool,
    pub t: HlOrderTypeWire,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
}

impl HlOrderWire {
    /// Constructs a canonical order wire struct from integer `1e-8` price & size (zero `f64`).
    pub fn from_fixed_e8(
        asset: u32,
        is_buy: bool,
        price_e8: i64,
        size_e8: i64,
        reduce_only: bool,
        tif: TimeInForce,
        cloid: Option<[u8; 16]>,
    ) -> Result<Self, HyperliquidCodecError> {
        if price_e8 <= 0 {
            return Err(HyperliquidCodecError::NonPositivePrice(price_e8));
        }
        if size_e8 <= 0 {
            return Err(HyperliquidCodecError::NonPositiveSize(size_e8));
        }
        let p = format_fixed_e8_wire(price_e8)?;
        let s = format_fixed_e8_wire(size_e8)
            .map_err(|_| HyperliquidCodecError::NonPositiveSize(size_e8))?;
        let c = cloid.map(|bytes| format!("0x{}", hex::encode(bytes)));
        Ok(Self {
            a: asset,
            b: is_buy,
            p,
            s,
            r: reduce_only,
            t: HlOrderTypeWire {
                limit: HlLimitTifWire { tif },
            },
            c,
        })
    }
}

/// Canonical cancel entry in a Hyperliquid `cancel` action (exact field order: `a, o`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlCancelWire {
    pub a: u32,
    pub o: u64,
}

/// Canonical Hyperliquid L1 exchange action payloads.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum HlExchangeAction {
    #[serde(rename = "order")]
    Order {
        orders: Vec<HlOrderWire>,
        grouping: OrderGrouping,
    },
    #[serde(rename = "cancel")]
    Cancel { cancels: Vec<HlCancelWire> },
    #[serde(rename = "updateLeverage")]
    UpdateLeverage {
        asset: u32,
        #[serde(rename = "isCross")]
        is_cross: bool,
        leverage: u32,
    },
    #[serde(rename = "updateIsolatedMargin")]
    UpdateIsolatedMargin {
        asset: u32,
        #[serde(rename = "isBuy")]
        is_buy: bool,
        ntli: i64,
    },
}

impl HlExchangeAction {
    /// Converts a strategy-emitted [`HyperliquidActionKind`] into its canonical wire payload.
    pub fn from_core_action(
        action: &HyperliquidActionKind,
        asset_id: u32,
        is_long_position: bool,
    ) -> Result<Self, HyperliquidCodecError> {
        match action {
            HyperliquidActionKind::PlaceOrder {
                is_buy,
                price_e8,
                size_e8,
                post_only,
                reduce_only,
                ..
            } => {
                let tif = if *post_only {
                    TimeInForce::Alo
                } else {
                    TimeInForce::Ioc
                };
                let order = HlOrderWire::from_fixed_e8(
                    asset_id,
                    *is_buy,
                    *price_e8,
                    *size_e8,
                    *reduce_only,
                    tif,
                    None,
                )?;
                Ok(Self::Order {
                    orders: vec![order],
                    grouping: OrderGrouping::Na,
                })
            }
            HyperliquidActionKind::CancelOrder { oid, .. } => Ok(Self::Cancel {
                cancels: vec![HlCancelWire {
                    a: asset_id,
                    o: *oid,
                }],
            }),
            HyperliquidActionKind::UpdateLeverage {
                leverage, is_cross, ..
            } => {
                if *leverage == 0 || *leverage > 100 {
                    return Err(HyperliquidCodecError::InvalidLeverage(*leverage));
                }
                Ok(Self::UpdateLeverage {
                    asset: asset_id,
                    is_cross: *is_cross,
                    leverage: *leverage,
                })
            }
            HyperliquidActionKind::UpdateIsolatedMargin { delta_usd_e8, .. } => {
                let ntli = usd_e8_to_hl_ntli(*delta_usd_e8)?;
                Ok(Self::UpdateIsolatedMargin {
                    asset: asset_id,
                    is_buy: is_long_position,
                    ntli,
                })
            }
        }
    }

    /// Validates wire invariants before hashing/signing.
    pub fn validate(&self) -> Result<(), HyperliquidCodecError> {
        match self {
            Self::Order { orders, .. } => {
                if orders.is_empty() {
                    return Err(HyperliquidCodecError::EmptyBatch);
                }
            }
            Self::Cancel { cancels } => {
                if cancels.is_empty() {
                    return Err(HyperliquidCodecError::EmptyBatch);
                }
            }
            Self::UpdateLeverage { leverage, .. } => {
                if *leverage == 0 || *leverage > 100 {
                    return Err(HyperliquidCodecError::InvalidLeverage(*leverage));
                }
            }
            Self::UpdateIsolatedMargin { ntli, .. } => {
                if *ntli == 0 {
                    return Err(HyperliquidCodecError::ZeroMarginDelta);
                }
            }
        }
        Ok(())
    }

    /// Encodes this action into canonical Hyperliquid MessagePack bytes (named-map key order).
    pub fn encode_msgpack(&self) -> Result<Vec<u8>, HyperliquidCodecError> {
        self.validate()?;
        let mut buf = Vec::with_capacity(128);
        match self {
            Self::Order { orders, grouping } => {
                mp_map_len(&mut buf, 3)?;
                mp_str(&mut buf, "type")?;
                mp_str(&mut buf, "order")?;
                mp_str(&mut buf, "orders")?;
                mp_array_len(&mut buf, orders.len())?;
                for ord in orders {
                    let field_count = if ord.c.is_some() { 7 } else { 6 };
                    mp_map_len(&mut buf, field_count)?;
                    mp_str(&mut buf, "a")?;
                    mp_u64(&mut buf, ord.a as u64);
                    mp_str(&mut buf, "b")?;
                    mp_bool(&mut buf, ord.b);
                    mp_str(&mut buf, "p")?;
                    mp_str(&mut buf, &ord.p)?;
                    mp_str(&mut buf, "s")?;
                    mp_str(&mut buf, &ord.s)?;
                    mp_str(&mut buf, "r")?;
                    mp_bool(&mut buf, ord.r);
                    mp_str(&mut buf, "t")?;
                    mp_map_len(&mut buf, 1)?;
                    mp_str(&mut buf, "limit")?;
                    mp_map_len(&mut buf, 1)?;
                    mp_str(&mut buf, "tif")?;
                    mp_str(&mut buf, ord.t.limit.tif.as_wire_str())?;
                    if let Some(cloid) = &ord.c {
                        mp_str(&mut buf, "c")?;
                        mp_str(&mut buf, cloid)?;
                    }
                }
                mp_str(&mut buf, "grouping")?;
                mp_str(&mut buf, grouping.as_wire_str())?;
            }
            Self::Cancel { cancels } => {
                mp_map_len(&mut buf, 2)?;
                mp_str(&mut buf, "type")?;
                mp_str(&mut buf, "cancel")?;
                mp_str(&mut buf, "cancels")?;
                mp_array_len(&mut buf, cancels.len())?;
                for c in cancels {
                    mp_map_len(&mut buf, 2)?;
                    mp_str(&mut buf, "a")?;
                    mp_u64(&mut buf, c.a as u64);
                    mp_str(&mut buf, "o")?;
                    mp_u64(&mut buf, c.o);
                }
            }
            Self::UpdateLeverage {
                asset,
                is_cross,
                leverage,
            } => {
                mp_map_len(&mut buf, 4)?;
                mp_str(&mut buf, "type")?;
                mp_str(&mut buf, "updateLeverage")?;
                mp_str(&mut buf, "asset")?;
                mp_u64(&mut buf, *asset as u64);
                mp_str(&mut buf, "isCross")?;
                mp_bool(&mut buf, *is_cross);
                mp_str(&mut buf, "leverage")?;
                mp_u64(&mut buf, *leverage as u64);
            }
            Self::UpdateIsolatedMargin {
                asset,
                is_buy,
                ntli,
            } => {
                mp_map_len(&mut buf, 4)?;
                mp_str(&mut buf, "type")?;
                mp_str(&mut buf, "updateIsolatedMargin")?;
                mp_str(&mut buf, "asset")?;
                mp_u64(&mut buf, *asset as u64);
                mp_str(&mut buf, "isBuy")?;
                mp_bool(&mut buf, *is_buy);
                mp_str(&mut buf, "ntli")?;
                mp_i64(&mut buf, *ntli);
            }
        }
        Ok(buf)
    }
}

/// Wire JSON signature object expected by Hyperliquid `/exchange`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlWireSignature {
    pub r: String,
    pub s: String,
    pub v: u8,
}

impl HlWireSignature {
    pub fn from_alloy(sig: Signature) -> Self {
        let r = format!("0x{:064x}", sig.r());
        let s = format!("0x{:064x}", sig.s());
        let v = if sig.v() { 28u8 } else { 27u8 };
        Self { r, s, v }
    }
}

/// Complete signed Hyperliquid L1 exchange request envelope ready for HTTP POST to `/exchange`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HlExchangeRequest {
    pub action: HlExchangeAction,
    pub nonce: u64,
    pub signature: HlWireSignature,
    #[serde(rename = "vaultAddress", skip_serializing_if = "Option::is_none")]
    pub vault_address: Option<Address>,
    #[serde(rename = "expiresAfter", skip_serializing_if = "Option::is_none")]
    pub expires_after: Option<u64>,
}

/// Signed Hyperliquid L1 action bundle including cryptographic verification metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedHlAction {
    pub request: HlExchangeRequest,
    pub connection_id: B256,
    pub eip712_digest: B256,
    pub raw_signature: Signature,
    pub signer_address: Address,
}

impl SignedHlAction {
    /// Recovers the Ethereum address directly from `(eip712_digest, raw_signature)`.
    pub fn recover_signer(&self) -> Result<Address, HyperliquidCodecError> {
        self.raw_signature
            .recover_address_from_prehash(&self.eip712_digest)
            .map_err(|e| HyperliquidCodecError::RecoveryFailed(e.to_string()))
    }
}

/// Returns the canonical Hyperliquid L1 EIP-712 domain:
/// `name = "Exchange"`, `version = "1"`, `chainId = 1337`, `verifyingContract = 0x0`.
pub fn hyperliquid_l1_domain() -> Eip712Domain {
    Eip712Domain {
        name: Some("Exchange".into()),
        version: Some("1".into()),
        chain_id: Some(U256::from(HYPERLIQUID_L1_CHAIN_ID)),
        verifying_contract: Some(Address::ZERO),
        salt: None,
    }
}

/// Computes the canonical Hyperliquid L1 `connectionId = keccak256(msgpack(action) || nonce_be8 || vault_tag [|| vault_20] [|| 0x00 || expires_be8])`.
pub fn compute_connection_id(
    action: &HlExchangeAction,
    vault_address: Option<Address>,
    nonce: u64,
    expires_after: Option<u64>,
) -> Result<B256, HyperliquidCodecError> {
    let mut preimage = action.encode_msgpack()?;
    preimage.extend_from_slice(&nonce.to_be_bytes());
    match vault_address {
        Some(vault) => {
            preimage.push(0x01);
            preimage.extend_from_slice(vault.as_slice());
        }
        None => {
            preimage.push(0x00);
        }
    }
    if let Some(exp) = expires_after {
        preimage.push(0x00);
        preimage.extend_from_slice(&exp.to_be_bytes());
    }
    Ok(keccak256(&preimage))
}

/// Signs any [`HlExchangeAction`] using Hyperliquid L1 phantom-agent EIP-712 via [`LocalEvmSigner`].
///
/// `is_mainnet = true` sets `Agent.source = "a"`; `false` (testnet) sets `Agent.source = "b"`.
pub fn sign_l1_action(
    signer: &LocalEvmSigner,
    action: &HlExchangeAction,
    vault_address: Option<Address>,
    nonce: u64,
    expires_after: Option<u64>,
    is_mainnet: bool,
) -> Result<SignedHlAction, HyperliquidCodecError> {
    let connection_id = compute_connection_id(action, vault_address, nonce, expires_after)?;
    let agent = Agent {
        source: if is_mainnet {
            "a".to_string()
        } else {
            "b".to_string()
        },
        connectionId: connection_id,
    };
    let domain = hyperliquid_l1_domain();
    let (eip712_digest, raw_signature) = signer.sign_eip712_struct(&domain, &agent)?;
    let signature = HlWireSignature::from_alloy(raw_signature);
    let request = HlExchangeRequest {
        action: action.clone(),
        nonce,
        signature,
        vault_address,
        expires_after,
    };
    Ok(SignedHlAction {
        request,
        connection_id,
        eip712_digest,
        raw_signature,
        signer_address: signer.address(),
    })
}

// ---------------------------------------------------------------------------
// Spec-exact minimal MessagePack encoder (zero external dependencies)
// ---------------------------------------------------------------------------

fn mp_bool(buf: &mut Vec<u8>, v: bool) {
    buf.push(if v { 0xc3 } else { 0xc2 });
}

fn mp_u64(buf: &mut Vec<u8>, v: u64) {
    if v <= 0x7f {
        buf.push(v as u8);
    } else if v <= u8::MAX as u64 {
        buf.push(0xcc);
        buf.push(v as u8);
    } else if v <= u16::MAX as u64 {
        buf.push(0xcd);
        buf.extend_from_slice(&(v as u16).to_be_bytes());
    } else if v <= u32::MAX as u64 {
        buf.push(0xce);
        buf.extend_from_slice(&(v as u32).to_be_bytes());
    } else {
        buf.push(0xcf);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

fn mp_i64(buf: &mut Vec<u8>, v: i64) {
    if v >= 0 {
        mp_u64(buf, v as u64);
    } else if v >= -32 {
        buf.push(v as i8 as u8);
    } else if v >= i8::MIN as i64 {
        buf.push(0xd0);
        buf.push(v as i8 as u8);
    } else if v >= i16::MIN as i64 {
        buf.push(0xd1);
        buf.extend_from_slice(&(v as i16).to_be_bytes());
    } else if v >= i32::MIN as i64 {
        buf.push(0xd2);
        buf.extend_from_slice(&(v as i32).to_be_bytes());
    } else {
        buf.push(0xd3);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

fn mp_str(buf: &mut Vec<u8>, s: &str) -> Result<(), HyperliquidCodecError> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    if len <= 31 {
        buf.push(0xa0 | (len as u8));
    } else if len <= u8::MAX as usize {
        buf.push(0xd9);
        buf.push(len as u8);
    } else if len <= u16::MAX as usize {
        buf.push(0xda);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        return Err(HyperliquidCodecError::MsgPackLimit(format!(
            "string length {len} exceeds u16::MAX"
        )));
    }
    buf.extend_from_slice(bytes);
    Ok(())
}

fn mp_array_len(buf: &mut Vec<u8>, len: usize) -> Result<(), HyperliquidCodecError> {
    if len <= 15 {
        buf.push(0x90 | (len as u8));
    } else if len <= u16::MAX as usize {
        buf.push(0xdc);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else if len <= u32::MAX as usize {
        buf.push(0xdd);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    } else {
        return Err(HyperliquidCodecError::MsgPackLimit(format!(
            "array length {len} exceeds u32::MAX"
        )));
    }
    Ok(())
}

fn mp_map_len(buf: &mut Vec<u8>, len: usize) -> Result<(), HyperliquidCodecError> {
    if len <= 15 {
        buf.push(0x80 | (len as u8));
    } else if len <= u16::MAX as usize {
        buf.push(0xde);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        return Err(HyperliquidCodecError::MsgPackLimit(format!(
            "map length {len} exceeds u16::MAX"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::address;

    // Standard Hardhat / Anvil well-known public test key #0 (NEVER a real secret).
    const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");

    #[test]
    fn fixed_e8_wire_formatting_strips_trailing_zeros_without_f64() {
        assert_eq!(format_fixed_e8_wire(128_65000000).unwrap(), "128.65");
        assert_eq!(format_fixed_e8_wire(100_00000000).unwrap(), "100");
        assert_eq!(format_fixed_e8_wire(5_000000).unwrap(), "0.05");
        assert_eq!(format_fixed_e8_wire(1).unwrap(), "0.00000001");
        assert_eq!(format_fixed_e8_wire(89_90500000).unwrap(), "89.905");
        assert!(matches!(
            format_fixed_e8_wire(0),
            Err(HyperliquidCodecError::NonPositivePrice(0))
        ));
        assert!(matches!(
            format_fixed_e8_wire(-500),
            Err(HyperliquidCodecError::NonPositivePrice(-500))
        ));
    }

    #[test]
    fn hip3_asset_id_computes_exact_dex_offsets_and_rejects_out_of_range() {
        // xyz is perpDexs[1], NVDA is index 2 => 100_000 + 1*10_000 + 2 = 110_002
        assert_eq!(hip3_asset_id(1, 2).unwrap(), 110_002);
        // para is perpDexs[8], NET is index 9 => 180_009
        assert_eq!(hip3_asset_id(8, 9).unwrap(), 180_009);
        // io is perpDexs[10], NVDA is index 14 => 200_014
        assert_eq!(hip3_asset_id(10, 14).unwrap(), 200_014);
        assert!(hip3_asset_id(0, 2).is_err());
        assert!(hip3_asset_id(1, 10_000).is_err());
    }

    #[test]
    fn usd_e8_to_ntli_rounds_topups_conservatively_up_and_withdrawals_toward_zero() {
        // Exact $100.00 => 100_000_000 micro-USDC
        assert_eq!(usd_e8_to_hl_ntli(UsdE8::from_dollars(100)).unwrap(), 100_000_000);
        // Sub-micro positive top-up (+1e-8) rounds UP to +1 micro-USDC (never under-funds)
        assert_eq!(usd_e8_to_hl_ntli(UsdE8(1)).unwrap(), 1);
        assert_eq!(usd_e8_to_hl_ntli(UsdE8(101)).unwrap(), 2);
        // Negative withdrawal (-199e-8 = -$0.00000199) truncates toward zero => -1 micro-USDC
        assert_eq!(usd_e8_to_hl_ntli(UsdE8(-199)).unwrap(), -1);
        assert!(usd_e8_to_hl_ntli(UsdE8::ZERO).is_err());
    }

    #[test]
    fn signs_all_four_l1_actions_deterministically_and_recovers_exact_signer() {
        let signer = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap();
        let nonce = 1_796_814_777_000u64;

        let actions = vec![
            // 1a. ALO post-only maker order
            HlExchangeAction::Order {
                orders: vec![
                    HlOrderWire::from_fixed_e8(
                        200_014,
                        false,
                        128_79500000,
                        4_00000000,
                        false,
                        TimeInForce::Alo,
                        Some([0x11; 16]),
                    )
                    .unwrap(),
                ],
                grouping: OrderGrouping::Na,
            },
            // 1b. IOC taker hedge order
            HlExchangeAction::Order {
                orders: vec![
                    HlOrderWire::from_fixed_e8(
                        110_002,
                        true,
                        128_68000000,
                        4_00000000,
                        false,
                        TimeInForce::Ioc,
                        None,
                    )
                    .unwrap(),
                ],
                grouping: OrderGrouping::Na,
            },
            // 2. Cancel
            HlExchangeAction::Cancel {
                cancels: vec![HlCancelWire {
                    a: 200_014,
                    o: 99_887_766,
                }],
            },
            // 3. Isolated leverage update (2x)
            HlExchangeAction::UpdateLeverage {
                asset: 110_002,
                is_cross: false,
                leverage: 2,
            },
            // 4. Isolated margin top-up (+$250.00 = 250_000_000 ntli)
            HlExchangeAction::UpdateIsolatedMargin {
                asset: 110_002,
                is_buy: true,
                ntli: 250_000_000,
            },
        ];

        for action in &actions {
            let signed_a = sign_l1_action(&signer, action, None, nonce, None, true).unwrap();
            let signed_b = sign_l1_action(&signer, action, None, nonce, None, true).unwrap();
            // RFC 6979 deterministic ECDSA: identical inputs produce bit-for-bit identical digest & sig
            assert_eq!(signed_a, signed_b);
            assert_eq!(signed_a.recover_signer().unwrap(), TEST_ADDR_0);
            assert!(signed_a.request.signature.v == 27 || signed_a.request.signature.v == 28);
            assert_eq!(signed_a.request.signature.r.len(), 66);
            assert_eq!(signed_a.request.signature.s.len(), 66);

            // Mainnet ("a") vs testnet ("b") must produce distinct EIP-712 digests but identical connectionId
            let signed_testnet = sign_l1_action(&signer, action, None, nonce, None, false).unwrap();
            assert_eq!(signed_a.connection_id, signed_testnet.connection_id);
            assert_ne!(signed_a.eip712_digest, signed_testnet.eip712_digest);
            assert_eq!(signed_testnet.recover_signer().unwrap(), TEST_ADDR_0);

            // Non-null vaultAddress or expiresAfter must alter connectionId
            let with_vault = sign_l1_action(
                &signer,
                action,
                Some(address!("0x88806a71d74ad0a510b350545c9ae490912f0888")),
                nonce,
                None,
                true,
            )
            .unwrap();
            assert_ne!(signed_a.connection_id, with_vault.connection_id);
            let with_exp =
                sign_l1_action(&signer, action, None, nonce, Some(nonce + 5_000), true).unwrap();
            assert_ne!(signed_a.connection_id, with_exp.connection_id);
        }
    }

    #[test]
    fn bridges_core_hyperliquid_action_kind_cleanly() {
        let act = HyperliquidActionKind::UpdateIsolatedMargin {
            dex: "xyz".to_string(),
            coin: "xyz:NBIS".to_string(),
            delta_usd_e8: UsdE8::from_dollars(125),
        };
        let wire = HlExchangeAction::from_core_action(&act, 110_086, false).unwrap();
        assert_eq!(
            wire,
            HlExchangeAction::UpdateIsolatedMargin {
                asset: 110_086,
                is_buy: false,
                ntli: 125_000_000,
            }
        );
    }

    #[test]
    fn msgpack_encoding_matches_canonical_hyperliquid_wire_bytes() {
        let act = HlExchangeAction::UpdateLeverage {
            asset: 110_002,
            is_cross: false,
            leverage: 2,
        };
        let bytes = act.encode_msgpack().unwrap();
        let mut expected = Vec::new();
        expected.push(0x84); // fixmap(4)
        expected.push(0xa4);
        expected.extend_from_slice(b"type");
        expected.push(0xae);
        expected.extend_from_slice(b"updateLeverage");
        expected.push(0xa5);
        expected.extend_from_slice(b"asset");
        expected.push(0xce); // uint32
        expected.extend_from_slice(&110_002u32.to_be_bytes());
        expected.push(0xa7);
        expected.extend_from_slice(b"isCross");
        expected.push(0xc2); // false
        expected.push(0xa8);
        expected.extend_from_slice(b"leverage");
        expected.push(0x02); // positive fixint 2
        assert_eq!(bytes, expected);
    }
}
