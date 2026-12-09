//! deBridge DLN (`DlnSource`, `DlnDestination`, `IDeBridgeGate`) compile-time Solidity ABI
//! bindings, calldata/event codecs, and pure-Rust integer (`U256`/`UsdE8`) all-in order evaluator.
//!
//! All contract addresses, selectors, and `maxOrderCountPerBatchEvmUnlock = 50` were verified
//! against deployed mainnet bytecode across Arbitrum, Base, BSC, Polygon, Avalanche, and HyperEVM.

use alloy_primitives::{Address, B256, Bytes, U256, address, keccak256};
use alloy_sol_types::{SolCall, SolEvent, SolValue, sol};
use mm_defi_core::{Bps, ChainId, MathError, RawAmount, UsdE8, Wei, mul_div_ceil};
use thiserror::Error;

/// Universal `DlnSource` proxy address across all 6 Phase-1 EVM chains.
pub const DLN_SOURCE_ADDRESS: Address = address!("0xeF4fB24aD0916217251F553c0596F8Edc630EB66");

/// Universal `DlnDestination` proxy address across all 6 Phase-1 EVM chains
/// (verified implementation `0xd9b4f9cacffb59f2b982ad3c45096e3aa4b4020e`, permissionless `onlyRole = false`).
pub const DLN_DESTINATION_ADDRESS: Address = address!("0xE7351Fd770A37282b91D153Ee690B63579D6dd7f");

/// `deBridgeGate` address on Arbitrum, BSC, Polygon, Avalanche, and HyperEVM.
pub const DEBRIDGE_GATE_UNIVERSAL_ADDRESS: Address =
    address!("0x43de2d77bf8027e25dbd179b491e8d64f38398aa");

/// `deBridgeGate` address on Base.
pub const DEBRIDGE_GATE_BASE_ADDRESS: Address =
    address!("0xc1656b63d9eeba6d114f6be19565177893e5bcbf");

/// deBridge protocol custom chain ID for HyperEVM (standard EVM chainId = `999`).
pub const DLN_HYPEREVM_CHAIN_ID: u64 = 100_000_022;

/// On-chain `DlnOrderLib.MAX_ADDRESS_LENGTH` hard cap (`uint8` length prefix in `encodeOrder`).
pub const MAX_DLN_ADDRESS_LENGTH: usize = 255;

/// Exact byte length of verified `DlnDestination.takeOrders(bytes32)` return tuple:
/// `(uint8 status, address takerAddress, uint32 giveChainId, uint256 bigGiveChainId)` = 4 × 32 bytes.
pub const TAKE_ORDERS_RETURN_LEN: usize = 128;

/// On-chain `DlnDestination.maxOrderCountPerBatchEvmUnlock()` hard cap verified on all 6 chains.
pub const MAX_BATCH_EVM_UNLOCK_ORDERS: usize = 50;

/// Phase-1 Pure-EVM chains supported by `dln_evm_filler`.
pub const DLN_PHASE1_CHAINS: [ChainId; 6] = [
    ChainId::Arbitrum,
    ChainId::Base,
    ChainId::Bsc,
    ChainId::Polygon,
    ChainId::Avalanche,
    ChainId::HyperEvm,
];

/// Returns the verified `deBridgeGate` contract address for a Phase-1 DLN chain.
#[inline]
pub const fn debridge_gate_address(chain: ChainId) -> Option<Address> {
    match chain {
        ChainId::Base => Some(DEBRIDGE_GATE_BASE_ADDRESS),
        ChainId::Arbitrum
        | ChainId::Bsc
        | ChainId::Polygon
        | ChainId::Avalanche
        | ChainId::HyperEvm => Some(DEBRIDGE_GATE_UNIVERSAL_ADDRESS),
        _ => None,
    }
}

/// Returns the Wave-2 on-chain measured `deBridgeGate.globalFixedNativeFee()` in wei.
#[inline]
pub const fn default_gate_fixed_native_fee(chain: ChainId) -> Option<Wei> {
    match chain {
        ChainId::Arbitrum | ChainId::Base => Some(Wei(1_000_000_000_000_000)), // 0.001 ETH
        ChainId::Bsc => Some(Wei(5_000_000_000_000_000)),                      // 0.005 BNB
        ChainId::Polygon => Some(Wei(500_000_000_000_000_000)),                // 0.5 POL
        ChainId::Avalanche => Some(Wei(50_000_000_000_000_000)),               // 0.05 AVAX
        ChainId::HyperEvm => Some(Wei(50_000_000_000_000_000)),                // 0.05 HYPE
        _ => None,
    }
}

/// Converts a canonical [`ChainId`] to the on-chain deBridge DLN chain ID (`HyperEVM = 100_000_022`).
#[inline]
pub const fn chain_to_dln_chain_id(chain: ChainId) -> Option<u64> {
    match chain {
        ChainId::Arbitrum => Some(42_161),
        ChainId::Base => Some(8_453),
        ChainId::Bsc => Some(56),
        ChainId::Polygon => Some(137),
        ChainId::Avalanche => Some(43_114),
        ChainId::HyperEvm => Some(DLN_HYPEREVM_CHAIN_ID),
        _ => None,
    }
}

/// Converts a canonical deBridge DLN chain ID to a Phase-1 [`ChainId`].
///
/// Strictly requires HyperEVM's DLN chain ID (`100_000_022`) and rejects native EVM `999`
/// so malformed/non-DLN chain IDs can never alias HyperEVM.
#[inline]
pub const fn dln_chain_id_to_chain(dln_chain_id: u64) -> Option<ChainId> {
    match dln_chain_id {
        42_161 => Some(ChainId::Arbitrum),
        8_453 => Some(ChainId::Base),
        56 => Some(ChainId::Bsc),
        137 => Some(ChainId::Polygon),
        43_114 => Some(ChainId::Avalanche),
        DLN_HYPEREVM_CHAIN_ID => Some(ChainId::HyperEvm),
        _ => None,
    }
}

sol! {
    /// Canonical `DlnOrderLib.Order` tuple used identically by `DlnSource` and `DlnDestination`.
    #[derive(Debug, PartialEq, Eq)]
    struct DlnOrder {
        uint64 makerOrderNonce;
        bytes makerSrc;
        uint256 giveChainId;
        bytes giveTokenAddress;
        uint256 giveAmount;
        uint256 takeChainId;
        bytes takeTokenAddress;
        uint256 takeAmount;
        bytes receiverDst;
        bytes givePatchAuthoritySrc;
        bytes orderAuthorityAddressDst;
        bytes allowedTakerDst;
        bytes allowedCancelBeneficiarySrc;
        bytes externalCall;
    }

    /// `DlnSource` (`0xeF4fB24aD0916217251F553c0596F8Edc630EB66`).
    interface IDlnSource {
        event CreatedOrder(
            DlnOrder order,
            bytes32 orderId,
            bytes affiliateFee,
            uint256 nativeFixFee,
            uint256 percentFee,
            uint32 referralCode,
            bytes metadata
        );

        function globalFixedNativeFee() external view returns (uint88);
    }

    /// `DlnDestination` (`0xE7351Fd770A37282b91D153Ee690B63579D6dd7f`).
    interface IDlnDestination {
        function fulfillOrder(
            DlnOrder memory _order,
            uint256 _fulFillAmount,
            bytes32 _orderId,
            bytes calldata _permitEnvelope,
            address _unlockAuthority
        ) external payable;

        function sendBatchEvmUnlock(
            bytes32[] calldata _orderIds,
            address _beneficiary,
            uint256 _executionFee
        ) external payable;

        function takeOrders(bytes32 _orderId) external view returns (
            uint8 status,
            address takerAddress,
            uint32 giveChainId,
            uint256 bigGiveChainId
        );

        function maxOrderCountPerBatchEvmUnlock() external view returns (uint256);

        function getOrderId(DlnOrder memory _order) external pure returns (bytes32);
    }

    /// `deBridgeGate` (`0x43de2d77...` universal / `0xc1656b63...` Base).
    interface IDeBridgeGate {
        function globalFixedNativeFee() external view returns (uint256);
    }
}

/// Canonical `keccak256` topic0 of `DlnSource.CreatedOrder(...)`.
pub const CREATED_ORDER_TOPIC0: B256 = IDlnSource::CreatedOrder::SIGNATURE_HASH;

/// Errors produced when encoding or decoding deBridge DLN calldata, logs, or return data.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum DlnCodecError {
    #[error("missing CreatedOrder topic0 in log")]
    MissingTopic0,
    #[error("unexpected CreatedOrder topic0: expected {expected}, got {actual}")]
    UnexpectedTopic0 { expected: B256, actual: B256 },
    #[error("ABI decode error: {0}")]
    AbiDecode(String),
    #[error("invalid EVM address length {len} in field '{field}' (expected 20 bytes)")]
    InvalidEvmAddressLen { field: &'static str, len: usize },
    #[error("DLN address field '{field}' length {len} exceeds MAX_ADDRESS_LENGTH ({MAX_DLN_ADDRESS_LENGTH})")]
    AddressTooLong { field: &'static str, len: usize },
    #[error("computed DlnOrderLib.getOrderId mismatch: computed {expected}, event carried {actual}")]
    OrderIdMismatch { expected: B256, actual: B256 },
    #[error("unsupported or out-of-range DLN chain ID {chain_id} in field '{field}'")]
    UnsupportedChainId { field: &'static str, chain_id: U256 },
    #[error("sendBatchEvmUnlock requires 1..={MAX_BATCH_EVM_UNLOCK_ORDERS} order IDs, got {count}")]
    InvalidBatchSize { count: usize },
    #[error("invalid DlnDestination.OrderTakeStatus discriminant {0}")]
    InvalidTakeStatus(u8),
    #[error("globalFixedNativeFee {0} overflows u128 wei")]
    FeeWeiOverflow(U256),
}

/// On-chain `DlnDestination.OrderTakeStatus` enum verified from `DlnDestination.sol`.
#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OrderTakeStatus {
    NotSet = 0,
    Fulfilled = 1,
    SentUnlock = 2,
    SentCancel = 3,
}

impl OrderTakeStatus {
    /// Returns `true` if the order has already been taken, unlocked, or canceled on destination.
    #[inline]
    pub const fn is_already_taken(self) -> bool {
        !matches!(self, Self::NotSet)
    }
}

impl TryFrom<u8> for OrderTakeStatus {
    type Error = DlnCodecError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        match value {
            0 => Ok(Self::NotSet),
            1 => Ok(Self::Fulfilled),
            2 => Ok(Self::SentUnlock),
            3 => Ok(Self::SentCancel),
            other => Err(DlnCodecError::InvalidTakeStatus(other)),
        }
    }
}

/// Decoded return value of `DlnDestination.takeOrders(bytes32)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TakeOrderState {
    pub status: OrderTakeStatus,
    pub taker_address: Address,
    pub give_chain_id: U256,
}

impl TakeOrderState {
    #[inline]
    pub const fn is_already_taken(&self) -> bool {
        self.status.is_already_taken()
    }
}

/// Decoded `DlnSource.CreatedOrder` log enriched with validated EVM addresses and chain IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecodedCreatedOrder {
    pub order_id: B256,
    pub order: DlnOrder,
    pub src_chain: ChainId,
    pub dst_chain: ChainId,
    pub give_token: Address,
    pub take_token: Address,
    pub allowed_taker_dst: Option<Address>,
    pub has_external_call: bool,
    pub native_fix_fee: U256,
    pub percent_fee: U256,
    pub referral_code: u32,
}

/// Computes the exact on-chain `DlnOrderLib.getOrderId(_order)` hash locally without an RPC call.
///
/// Matches verified mainnet `DlnOrderLib.encodeOrder(_order, false)` byte-for-byte
/// (`DlnDestination` impl `0xd9b4f9cacffb59f2b982ad3c45096e3aa4b4020e`).
pub fn get_order_id(order: &DlnOrder) -> Result<B256, DlnCodecError> {
    let encoded = encode_order_packed(order)?;
    Ok(keccak256(&encoded))
}

fn push_len_prefixed(
    buf: &mut Vec<u8>,
    field: &'static str,
    bytes: &[u8],
) -> Result<(), DlnCodecError> {
    if bytes.len() > MAX_DLN_ADDRESS_LENGTH {
        return Err(DlnCodecError::AddressTooLong {
            field,
            len: bytes.len(),
        });
    }
    buf.push(bytes.len() as u8);
    buf.extend_from_slice(bytes);
    Ok(())
}

/// Canonical packed serialization matching `DlnOrderLib.encodeOrder(_order, false)`.
fn encode_order_packed(order: &DlnOrder) -> Result<Vec<u8>, DlnCodecError> {
    let cap = 8
        + 128
        + 9
        + order.makerSrc.len()
        + order.giveTokenAddress.len()
        + order.takeTokenAddress.len()
        + order.receiverDst.len()
        + order.givePatchAuthoritySrc.len()
        + order.orderAuthorityAddressDst.len()
        + order.allowedTakerDst.len()
        + order.allowedCancelBeneficiarySrc.len()
        + if order.externalCall.is_empty() { 0 } else { 32 };
    let mut buf = Vec::with_capacity(cap);

    buf.extend_from_slice(&order.makerOrderNonce.to_be_bytes());
    push_len_prefixed(&mut buf, "makerSrc", &order.makerSrc)?;
    buf.extend_from_slice(&order.giveChainId.to_be_bytes::<32>());
    push_len_prefixed(&mut buf, "giveTokenAddress", &order.giveTokenAddress)?;
    buf.extend_from_slice(&order.giveAmount.to_be_bytes::<32>());
    buf.extend_from_slice(&order.takeChainId.to_be_bytes::<32>());
    push_len_prefixed(&mut buf, "takeTokenAddress", &order.takeTokenAddress)?;
    buf.extend_from_slice(&order.takeAmount.to_be_bytes::<32>());
    push_len_prefixed(&mut buf, "receiverDst", &order.receiverDst)?;
    push_len_prefixed(
        &mut buf,
        "givePatchAuthoritySrc",
        &order.givePatchAuthoritySrc,
    )?;
    push_len_prefixed(
        &mut buf,
        "orderAuthorityAddressDst",
        &order.orderAuthorityAddressDst,
    )?;
    push_len_prefixed(&mut buf, "allowedTakerDst", &order.allowedTakerDst)?;
    push_len_prefixed(
        &mut buf,
        "allowedCancelBeneficiarySrc",
        &order.allowedCancelBeneficiarySrc,
    )?;

    if order.externalCall.is_empty() {
        buf.push(0u8);
    } else {
        buf.push(1u8);
        let ext_hash = keccak256(&order.externalCall);
        buf.extend_from_slice(ext_hash.as_slice());
    }

    Ok(buf)
}

/// Decodes a raw EVM log emitted by `DlnSource.CreatedOrder(...)` and verifies local
/// `get_order_id(&order) == event.orderId`.
pub fn decode_created_order_log(
    topics: &[B256],
    data: &[u8],
) -> Result<DecodedCreatedOrder, DlnCodecError> {
    let topic0 = *topics.first().ok_or(DlnCodecError::MissingTopic0)?;
    if topic0 != IDlnSource::CreatedOrder::SIGNATURE_HASH {
        return Err(DlnCodecError::UnexpectedTopic0 {
            expected: IDlnSource::CreatedOrder::SIGNATURE_HASH,
            actual: topic0,
        });
    }

    let decoded = IDlnSource::CreatedOrder::decode_raw_log(topics.iter().copied(), data)
        .map_err(|e| DlnCodecError::AbiDecode(e.to_string()))?;

    let computed_id = get_order_id(&decoded.order)?;
    if computed_id != decoded.orderId {
        return Err(DlnCodecError::OrderIdMismatch {
            expected: computed_id,
            actual: decoded.orderId,
        });
    }

    let src_chain = u256_to_dln_chain("giveChainId", decoded.order.giveChainId)?;
    let dst_chain = u256_to_dln_chain("takeChainId", decoded.order.takeChainId)?;
    let give_token = parse_evm_address("giveTokenAddress", &decoded.order.giveTokenAddress)?;
    let take_token = parse_evm_address("takeTokenAddress", &decoded.order.takeTokenAddress)?;
    let allowed_taker_dst = if decoded.order.allowedTakerDst.is_empty() {
        None
    } else {
        Some(parse_evm_address(
            "allowedTakerDst",
            &decoded.order.allowedTakerDst,
        )?)
    };
    let has_external_call = !decoded.order.externalCall.is_empty();

    Ok(DecodedCreatedOrder {
        order_id: decoded.orderId,
        order: decoded.order,
        src_chain,
        dst_chain,
        give_token,
        take_token,
        allowed_taker_dst,
        has_external_call,
        native_fix_fee: decoded.nativeFixFee,
        percent_fee: decoded.percentFee,
        referral_code: decoded.referralCode,
    })
}

/// ABI-encodes a [`DlnOrder`] tuple for storage inside `DefiPayload::DlnOrderCreated::raw_order_data`.
#[inline]
pub fn encode_dln_order(order: &DlnOrder) -> Bytes {
    Bytes::from(order.abi_encode())
}

/// ABI-decodes a [`DlnOrder`] tuple from `raw_order_data`.
#[inline]
pub fn decode_dln_order(data: &[u8]) -> Result<DlnOrder, DlnCodecError> {
    DlnOrder::abi_decode(data).map_err(|e| DlnCodecError::AbiDecode(e.to_string()))
}

/// Encodes `DlnDestination.fulfillOrder(Order,uint256,bytes32,bytes,address)` calldata.
#[inline]
pub fn encode_fulfill_order_calldata(
    order: DlnOrder,
    fulfill_amount: U256,
    order_id: B256,
    permit_envelope: Bytes,
    unlock_authority: Address,
) -> Bytes {
    let call = IDlnDestination::fulfillOrderCall {
        _order: order,
        _fulFillAmount: fulfill_amount,
        _orderId: order_id,
        _permitEnvelope: permit_envelope,
        _unlockAuthority: unlock_authority,
    };
    Bytes::from(call.abi_encode())
}

/// Decodes `DlnDestination.fulfillOrder` calldata (including 4-byte selector validation).
#[inline]
pub fn decode_fulfill_order_calldata(
    calldata: &[u8],
) -> Result<IDlnDestination::fulfillOrderCall, DlnCodecError> {
    IDlnDestination::fulfillOrderCall::abi_decode(calldata)
        .map_err(|e| DlnCodecError::AbiDecode(e.to_string()))
}

/// Encodes `DlnDestination.sendBatchEvmUnlock(bytes32[],address,uint256)` calldata.
///
/// Enforces the on-chain `1..=50` (`MAX_BATCH_EVM_UNLOCK_ORDERS`) batch size invariant.
pub fn encode_send_batch_evm_unlock_calldata(
    order_ids: Vec<B256>,
    beneficiary: Address,
    execution_fee: U256,
) -> Result<Bytes, DlnCodecError> {
    if order_ids.is_empty() || order_ids.len() > MAX_BATCH_EVM_UNLOCK_ORDERS {
        return Err(DlnCodecError::InvalidBatchSize {
            count: order_ids.len(),
        });
    }
    let call = IDlnDestination::sendBatchEvmUnlockCall {
        _orderIds: order_ids,
        _beneficiary: beneficiary,
        _executionFee: execution_fee,
    };
    Ok(Bytes::from(call.abi_encode()))
}

/// Decodes `DlnDestination.sendBatchEvmUnlock` calldata (including 4-byte selector validation).
#[inline]
pub fn decode_send_batch_evm_unlock_calldata(
    calldata: &[u8],
) -> Result<IDlnDestination::sendBatchEvmUnlockCall, DlnCodecError> {
    IDlnDestination::sendBatchEvmUnlockCall::abi_decode(calldata)
        .map_err(|e| DlnCodecError::AbiDecode(e.to_string()))
}

/// Encodes `DlnDestination.takeOrders(bytes32)` view calldata.
#[inline]
pub fn encode_take_orders_calldata(order_id: B256) -> Bytes {
    Bytes::from(IDlnDestination::takeOrdersCall { _orderId: order_id }.abi_encode())
}

/// Decodes `DlnDestination.takeOrders(bytes32)` return data.
///
/// Verified against deployed mainnet `0xd9b4f9cacffb59f2b982ad3c45096e3aa4b4020e` and HyperEVM
/// `0xaab4fbbe7a268d832cb225d13d9e65699f031b52`: returns exact 128-byte 4-word tuple
/// `(uint8 status, address takerAddress, uint32 giveChainId, uint256 bigGiveChainId)`.
pub fn decode_take_orders_return(data: &[u8]) -> Result<TakeOrderState, DlnCodecError> {
    if data.len() != TAKE_ORDERS_RETURN_LEN {
        return Err(DlnCodecError::AbiDecode(format!(
            "takeOrders return must be exactly {TAKE_ORDERS_RETURN_LEN} bytes (4 ABI words), got {}",
            data.len()
        )));
    }
    let ret = IDlnDestination::takeOrdersCall::abi_decode_returns_validate(data)
        .map_err(|e| DlnCodecError::AbiDecode(e.to_string()))?;
    let status = OrderTakeStatus::try_from(ret.status)?;
    let give_chain_id = if ret.giveChainId != 0 {
        U256::from(ret.giveChainId)
    } else {
        ret.bigGiveChainId
    };
    Ok(TakeOrderState {
        status,
        taker_address: ret.takerAddress,
        give_chain_id,
    })
}

/// Encodes `IDeBridgeGate.globalFixedNativeFee()` view calldata.
#[inline]
pub fn encode_global_fixed_native_fee_calldata() -> Bytes {
    Bytes::from(IDeBridgeGate::globalFixedNativeFeeCall {}.abi_encode())
}

/// Decodes `IDeBridgeGate.globalFixedNativeFee()` return data into [`Wei`].
pub fn decode_global_fixed_native_fee_return(data: &[u8]) -> Result<Wei, DlnCodecError> {
    let fee_u256 = IDeBridgeGate::globalFixedNativeFeeCall::abi_decode_returns(data)
        .map_err(|e| DlnCodecError::AbiDecode(e.to_string()))?;
    let fee_u128 = u128::try_from(fee_u256).map_err(|_| DlnCodecError::FeeWeiOverflow(fee_u256))?;
    Ok(Wei(fee_u128))
}

fn parse_evm_address(field: &'static str, raw: &[u8]) -> Result<Address, DlnCodecError> {
    if raw.len() != 20 {
        return Err(DlnCodecError::InvalidEvmAddressLen {
            field,
            len: raw.len(),
        });
    }
    Ok(Address::from_slice(raw))
}

fn u256_to_dln_chain(field: &'static str, raw: U256) -> Result<ChainId, DlnCodecError> {
    let id = u64::try_from(raw)
        .map_err(|_| DlnCodecError::UnsupportedChainId { field, chain_id: raw })?;
    dln_chain_id_to_chain(id).ok_or(DlnCodecError::UnsupportedChainId { field, chain_id: raw })
}

/// Pure-integer input parameters for evaluating a candidate DLN EVM order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DlnOrderEvalInput {
    /// Raw token units the maker locked on `src_chain` (what the filler claims upon unlock).
    pub give_amount: RawAmount,
    pub give_decimals: u8,
    /// Reference USD price of `give_token` in fixed-point `1e-8` (`$1.00 = 100_000_000`).
    pub give_price_usd_e8: i64,
    /// Raw token units the filler must deliver on `dst_chain`.
    pub take_amount: RawAmount,
    pub take_decimals: u8,
    /// Reference USD price of `take_token` in fixed-point `1e-8`.
    pub take_price_usd_e8: i64,
    /// Destination-chain gas cost for `fulfillOrder` in `UsdE8` (conservatively rounded UP).
    pub dst_gas_cost_usd_e8: UsdE8,
    /// All-in CEX perp hedge fee + slippage cost in basis points (`0` for same-asset/stable fills).
    pub cex_hedge_bps: u32,
    /// Live `deBridgeGate.globalFixedNativeFee()` in wei on `dst_chain`.
    pub gate_fix_fee_wei: Wei,
    /// Non-zero relayer execution fee (`_executionFee`) paid in `dst_chain` native token on
    /// `sendBatchEvmUnlock` so deBridge keepers execute `claimBatchUnlock` on `src_chain`.
    pub unlock_execution_fee_wei: Wei,
    /// Fresh USD price of `dst_chain` native gas token in `1e-8`.
    pub dst_native_price_usd_e8: i64,
    /// Destination-chain gas cost for `sendBatchEvmUnlock` in `UsdE8` (conservatively rounded UP).
    pub unlock_gas_cost_usd_e8: UsdE8,
    /// Source-chain gas cost allowance for `claimBatchUnlock` in `UsdE8` (conservatively rounded UP).
    pub claim_gas_cost_usd_e8: UsdE8,
    /// Conservative amortization divisor for unlock costs (`1..=50`; use `1` for worst-case
    /// single-order age-triggered unlock viability).
    pub unlock_batch_target: u32,
    /// Periodic CCTP / CEX inventory rebalancing reserve in basis points.
    pub rebalance_reserve_bps: u32,
}

/// Pure-integer all-in evaluation breakdown for a candidate DLN order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DlnOrderEvalOutput {
    /// Value of `giveAmount` rounded DOWN (conservative proceeds).
    pub give_value_usd_e8: UsdE8,
    /// Value of `takeAmount` rounded UP (conservative outlay).
    pub take_value_usd_e8: UsdE8,
    /// `give_value_usd_e8 - take_value_usd_e8`.
    pub gross_spread_usd_e8: UsdE8,
    pub dst_gas_cost_usd_e8: UsdE8,
    /// `ceil(take_value * cex_hedge_bps / 10_000)`.
    pub cex_hedge_cost_usd_e8: UsdE8,
    /// Unamortized total unlock bundle cost (`ceil_usd(gate_fee + exec_fee) + unlock_gas + claim_gas`).
    pub full_unlock_cost_usd_e8: UsdE8,
    /// `ceil(full_unlock_cost_usd_e8 / unlock_batch_target)`.
    pub amortized_unlock_fee_usd_e8: UsdE8,
    /// `ceil(take_value * rebalance_reserve_bps / 10_000)`.
    pub rebalance_reserve_usd_e8: UsdE8,
    /// `dst_gas + cex_hedge + amortized_unlock + rebalance_reserve`.
    pub total_cost_usd_e8: UsdE8,
    /// `gross_spread - total_cost`.
    pub net_profit_usd_e8: UsdE8,
    /// `floor(net_profit * 10_000 / take_value)`.
    pub net_edge_bps: Bps,
}

/// Evaluates all-in DLN fill profitability using strictly checked integer math (`U256`/`UsdE8`),
/// zero `f64`, with conservative rounding:
/// - `giveAmount` proceeds rounded **DOWN** (`floor`)
/// - `takeAmount` outlay and every cost component rounded **UP** (`ceil`)
/// - `net_edge_bps` rounded **DOWN** toward `-inf`
///
/// Formula:
/// `full_unlock_cost = ceil_usd(gate_fix_fee + unlock_execution_fee) + unlock_gas + claim_gas`
/// `net_profit_e8 = value_floor(giveAmount) - value_ceil(takeAmount) - dst_gas - cex_hedge_cost - ceil(full_unlock_cost / batch_divisor) - rebalance_reserve`
pub fn evaluate_dln_order(input: &DlnOrderEvalInput) -> Result<DlnOrderEvalOutput, MathError> {
    if input.unlock_batch_target == 0
        || (input.unlock_batch_target as usize) > MAX_BATCH_EVM_UNLOCK_ORDERS
    {
        return Err(MathError::DivisionByZero);
    }
    if input.dst_gas_cost_usd_e8.0 < 0
        || input.unlock_gas_cost_usd_e8.0 < 0
        || input.claim_gas_cost_usd_e8.0 < 0
    {
        return Err(MathError::NegativeAmount);
    }

    let give_value_usd_e8 = input
        .give_amount
        .to_usd_e8_floor(input.give_decimals, input.give_price_usd_e8)?;
    let take_value_usd_e8 = input
        .take_amount
        .to_usd_e8_ceil(input.take_decimals, input.take_price_usd_e8)?;
    if take_value_usd_e8.0 <= 0 {
        return Err(MathError::DivisionByZero);
    }

    let gross_spread_usd_e8 = give_value_usd_e8.checked_sub(take_value_usd_e8)?;
    let cex_hedge_cost_usd_e8 = take_value_usd_e8.scale_bps_ceil(input.cex_hedge_bps)?;

    let combined_native_fee_wei = input
        .gate_fix_fee_wei
        .0
        .checked_add(input.unlock_execution_fee_wei.0)
        .ok_or(MathError::Overflow)?;
    let gate_and_exec_fee_usd_e8 =
        Wei(combined_native_fee_wei).to_usd_e8_ceil(input.dst_native_price_usd_e8)?;
    let full_unlock_cost_usd_e8 = gate_and_exec_fee_usd_e8
        .checked_add(input.unlock_gas_cost_usd_e8)?
        .checked_add(input.claim_gas_cost_usd_e8)?;

    let amortized_u256 = mul_div_ceil(
        U256::from(full_unlock_cost_usd_e8.0 as u128),
        U256::from(1u64),
        U256::from(input.unlock_batch_target as u64),
    )?;
    let amortized_i128 = i128::try_from(
        u128::try_from(amortized_u256).map_err(|_| MathError::Overflow)?,
    )
    .map_err(|_| MathError::Overflow)?;
    let amortized_unlock_fee_usd_e8 = UsdE8(amortized_i128);

    let rebalance_reserve_usd_e8 =
        take_value_usd_e8.scale_bps_ceil(input.rebalance_reserve_bps)?;

    let total_cost_usd_e8 = input
        .dst_gas_cost_usd_e8
        .checked_add(cex_hedge_cost_usd_e8)?
        .checked_add(amortized_unlock_fee_usd_e8)?
        .checked_add(rebalance_reserve_usd_e8)?;

    let net_profit_usd_e8 = gross_spread_usd_e8.checked_sub(total_cost_usd_e8)?;
    let net_edge_bps = UsdE8::ratio_bps_floor(net_profit_usd_e8, take_value_usd_e8)?;

    Ok(DlnOrderEvalOutput {
        give_value_usd_e8,
        take_value_usd_e8,
        gross_spread_usd_e8,
        dst_gas_cost_usd_e8: input.dst_gas_cost_usd_e8,
        cex_hedge_cost_usd_e8,
        full_unlock_cost_usd_e8,
        amortized_unlock_fee_usd_e8,
        rebalance_reserve_usd_e8,
        total_cost_usd_e8,
        net_profit_usd_e8,
        net_edge_bps,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::keccak256;

    fn sample_order(give_chain: ChainId, take_chain: ChainId) -> DlnOrder {
        DlnOrder {
            makerOrderNonce: 42,
            makerSrc: Bytes::copy_from_slice(
                address!("0x1111111111111111111111111111111111111111").as_slice(),
            ),
            giveChainId: U256::from(chain_to_dln_chain_id(give_chain).unwrap()),
            giveTokenAddress: Bytes::copy_from_slice(
                address!("0xb88339cb7199b77e23db6e890353e22632ba630f").as_slice(),
            ),
            giveAmount: U256::from(1_703_504_097u64),
            takeChainId: U256::from(chain_to_dln_chain_id(take_chain).unwrap()),
            takeTokenAddress: Bytes::copy_from_slice(Address::ZERO.as_slice()),
            takeAmount: U256::from(1_170_583_666_150_557_570u128),
            receiverDst: Bytes::copy_from_slice(
                address!("0x2222222222222222222222222222222222222222").as_slice(),
            ),
            givePatchAuthoritySrc: Bytes::copy_from_slice(
                address!("0x1111111111111111111111111111111111111111").as_slice(),
            ),
            orderAuthorityAddressDst: Bytes::copy_from_slice(
                address!("0x2222222222222222222222222222222222222222").as_slice(),
            ),
            allowedTakerDst: Bytes::new(),
            allowedCancelBeneficiarySrc: Bytes::new(),
            externalCall: Bytes::new(),
        }
    }

    #[test]
    fn dln_selectors_and_event_topic0_match_canonical_solidity_keccak() {
        let order_tuple = "(uint64,bytes,uint256,bytes,uint256,uint256,bytes,uint256,bytes,bytes,bytes,bytes,bytes,bytes)";

        let fulfill_sig = format!("fulfillOrder({order_tuple},uint256,bytes32,bytes,address)");
        assert_eq!(
            IDlnDestination::fulfillOrderCall::SELECTOR,
            keccak256(fulfill_sig.as_bytes())[..4]
        );

        let batch_sig = "sendBatchEvmUnlock(bytes32[],address,uint256)";
        assert_eq!(
            IDlnDestination::sendBatchEvmUnlockCall::SELECTOR,
            keccak256(batch_sig.as_bytes())[..4]
        );

        let take_orders_sig = "takeOrders(bytes32)";
        assert_eq!(
            IDlnDestination::takeOrdersCall::SELECTOR,
            keccak256(take_orders_sig.as_bytes())[..4]
        );

        let gate_fee_sig = "globalFixedNativeFee()";
        assert_eq!(
            IDeBridgeGate::globalFixedNativeFeeCall::SELECTOR,
            keccak256(gate_fee_sig.as_bytes())[..4]
        );

        let created_sig = format!(
            "CreatedOrder({order_tuple},bytes32,bytes,uint256,uint256,uint32,bytes)"
        );
        assert_eq!(
            IDlnSource::CreatedOrder::SIGNATURE_HASH,
            keccak256(created_sig.as_bytes())
        );
    }

    use alloy_primitives::b256;

    #[test]
    fn get_order_id_matches_verified_live_mainnet_dln_order_vector() {
        // Real Polygon (137) -> Base (8453) order fetched from stats-api.dln.trade/api/Orders/0x1debc15e...
        let maker = address!("0x3188e2480b0c15a4c0f0bb043aa424e5e5edcba6");
        let order = DlnOrder {
            makerOrderNonce: 1_796_455_851_171,
            makerSrc: Bytes::copy_from_slice(maker.as_slice()),
            giveChainId: U256::from(137u64),
            giveTokenAddress: Bytes::copy_from_slice(
                address!("0xecae5e66d7f2bae250dff839216a01c2702adffd").as_slice(),
            ),
            giveAmount: U256::from_str_radix("128837333299046724576000000000000000000000", 10)
                .unwrap(),
            takeChainId: U256::from(8_453u64),
            takeTokenAddress: Bytes::copy_from_slice(
                address!("0x6cdcb1c4a4d1c3c6d054b27ac5b77e89eafb971d").as_slice(),
            ),
            takeAmount: U256::from(1_000_000_000_000_000_000u128),
            receiverDst: Bytes::copy_from_slice(maker.as_slice()),
            givePatchAuthoritySrc: Bytes::copy_from_slice(maker.as_slice()),
            orderAuthorityAddressDst: Bytes::copy_from_slice(maker.as_slice()),
            allowedTakerDst: Bytes::new(),
            allowedCancelBeneficiarySrc: Bytes::new(),
            externalCall: Bytes::new(),
        };

        let expected = b256!("1debc15eace5eb834ca4d4aa7955bf335ce0ab58b13a9871b3f9d97a7e79c614");
        assert_eq!(get_order_id(&order).unwrap(), expected);

        // Mutating any single field changes the order ID
        let mut mutated = order.clone();
        mutated.makerOrderNonce += 1;
        assert_ne!(get_order_id(&mutated).unwrap(), expected);

        // Non-empty externalCall hashes keccak256(externalCall)
        let mut with_ext = order;
        with_ext.externalCall = Bytes::from_static(&[0x01, 0x02, 0x03]);
        assert_ne!(get_order_id(&with_ext).unwrap(), expected);
    }

    #[test]
    fn created_order_log_and_calldata_round_trip_and_enforce_batch_cap() {
        let order = sample_order(ChainId::HyperEvm, ChainId::Base);
        let order_id = get_order_id(&order).unwrap();

        // Encode & decode DlnOrder tuple
        let encoded_order = encode_dln_order(&order);
        assert_eq!(decode_dln_order(&encoded_order).unwrap(), order);

        // Encode & decode CreatedOrder log (verified against local get_order_id)
        let ev = IDlnSource::CreatedOrder {
            order: order.clone(),
            orderId: order_id,
            affiliateFee: Bytes::new(),
            nativeFixFee: U256::from(50_000_000_000_000_000u128),
            percentFee: U256::from(681_401u64),
            referralCode: 0,
            metadata: Bytes::new(),
        };
        let log_data = ev.encode_log_data();
        let decoded_log = decode_created_order_log(log_data.topics(), &log_data.data).unwrap();
        assert_eq!(decoded_log.order_id, order_id);
        assert_eq!(decoded_log.src_chain, ChainId::HyperEvm);
        assert_eq!(decoded_log.dst_chain, ChainId::Base);
        assert_eq!(decoded_log.take_token, Address::ZERO);
        assert_eq!(decoded_log.allowed_taker_dst, None);
        assert!(!decoded_log.has_external_call);

        // Forged orderId in CreatedOrder log MUST fail loudly with OrderIdMismatch
        let forged_ev = IDlnSource::CreatedOrder {
            order: order.clone(),
            orderId: B256::repeat_byte(0x58),
            affiliateFee: Bytes::new(),
            nativeFixFee: U256::from(50_000_000_000_000_000u128),
            percentFee: U256::from(681_401u64),
            referralCode: 0,
            metadata: Bytes::new(),
        };
        let forged_log = forged_ev.encode_log_data();
        assert_eq!(
            decode_created_order_log(forged_log.topics(), &forged_log.data),
            Err(DlnCodecError::OrderIdMismatch {
                expected: order_id,
                actual: B256::repeat_byte(0x58),
            })
        );

        // fulfillOrder calldata round-trip
        let unlock_auth = address!("0x3333333333333333333333333333333333333333");
        let fulfill_cd = encode_fulfill_order_calldata(
            order.clone(),
            order.takeAmount,
            order_id,
            Bytes::new(),
            unlock_auth,
        );
        let fulfill_dec = decode_fulfill_order_calldata(&fulfill_cd).unwrap();
        assert_eq!(fulfill_dec._orderId, order_id);
        assert_eq!(fulfill_dec._fulFillAmount, order.takeAmount);
        assert_eq!(fulfill_dec._unlockAuthority, unlock_auth);

        // sendBatchEvmUnlock enforces 1..=50 order cap
        assert_eq!(
            encode_send_batch_evm_unlock_calldata(Vec::new(), unlock_auth, U256::ZERO),
            Err(DlnCodecError::InvalidBatchSize { count: 0 })
        );
        let fifty_one = vec![order_id; MAX_BATCH_EVM_UNLOCK_ORDERS + 1];
        assert_eq!(
            encode_send_batch_evm_unlock_calldata(fifty_one, unlock_auth, U256::ZERO),
            Err(DlnCodecError::InvalidBatchSize { count: 51 })
        );

        let fifty = (0u8..50).map(B256::repeat_byte).collect::<Vec<_>>();
        let exec_fee = U256::from(200_000_000_000_000u128);
        let batch_cd =
            encode_send_batch_evm_unlock_calldata(fifty.clone(), unlock_auth, exec_fee).unwrap();
        let batch_dec = decode_send_batch_evm_unlock_calldata(&batch_cd).unwrap();
        assert_eq!(batch_dec._orderIds, fifty);
        assert_eq!(batch_dec._beneficiary, unlock_auth);
        assert_eq!(batch_dec._executionFee, exec_fee);

        // takeOrders return decoding (exact 128-byte 4-word verified tuple)
        let ret_bytes = IDlnDestination::takeOrdersCall::abi_encode_returns(
            &IDlnDestination::takeOrdersReturn {
                status: 1,
                takerAddress: unlock_auth,
                giveChainId: DLN_HYPEREVM_CHAIN_ID as u32,
                bigGiveChainId: U256::ZERO,
            },
        );
        assert_eq!(ret_bytes.len(), TAKE_ORDERS_RETURN_LEN);
        let take_state = decode_take_orders_return(&ret_bytes).unwrap();
        assert_eq!(take_state.status, OrderTakeStatus::Fulfilled);
        assert!(take_state.is_already_taken());
        assert_eq!(take_state.taker_address, unlock_auth);
        assert_eq!(take_state.give_chain_id, U256::from(DLN_HYPEREVM_CHAIN_ID));

        // Truncated (3-word) or oversized takeOrders return data MUST fail loudly
        assert!(matches!(
            decode_take_orders_return(&ret_bytes[..96]),
            Err(DlnCodecError::AbiDecode(_))
        ));
        let mut oversized = ret_bytes.clone();
        oversized.extend_from_slice(&[0u8; 32]);
        assert!(matches!(
            decode_take_orders_return(&oversized),
            Err(DlnCodecError::AbiDecode(_))
        ));

        // globalFixedNativeFee return decoding
        let fee_bytes = U256::from(1_000_000_000_000_000u128).abi_encode();
        assert_eq!(
            decode_global_fixed_native_fee_return(&fee_bytes).unwrap(),
            Wei(1_000_000_000_000_000)
        );
    }

    #[test]
    fn order_evaluator_matches_real_wave2_cross_asset_fill_and_rounds_conservatively() {
        // Real Wave-2 order 0x58a5d7d953d90b61:
        // HyperEVM:USDC (1,703.504097 USDC, 6 dec) -> Base:ETH (1.170583666150557570 ETH, 18 dec)
        // ETH @ $1,447.13 => take_value ~= $1,693.9867... -> gross spread ~= $9.51 (~56 bps)
        // Evaluated with worst-case single-order unlock (divisor = 1) + non-zero execution fee + unlock/claim gas!
        let eval = evaluate_dln_order(&DlnOrderEvalInput {
            give_amount: RawAmount::from_u128(1_703_504_097),
            give_decimals: 6,
            give_price_usd_e8: 100_000_000, // $1.00
            take_amount: RawAmount::from_u128(1_170_583_666_150_557_570),
            take_decimals: 18,
            take_price_usd_e8: 144_713_000_000, // $1,447.13
            dst_gas_cost_usd_e8: UsdE8::from_cents(10), // $0.10 Base gas
            cex_hedge_bps: 5,                   // 5 bps Hyperliquid taker + slip
            gate_fix_fee_wei: default_gate_fixed_native_fee(ChainId::Base).unwrap(), // 0.001 ETH
            unlock_execution_fee_wei: Wei(200_000_000_000_000), // 0.0002 ETH relayer fee
            dst_native_price_usd_e8: 144_713_000_000,
            unlock_gas_cost_usd_e8: UsdE8::from_cents(5),
            claim_gas_cost_usd_e8: UsdE8::from_cents(5),
            unlock_batch_target: 1, // conservative worst-case single-order unlock
            rebalance_reserve_bps: 3,
        })
        .unwrap();

        // Give value exact: $1,703.504097 = 170_350_409_700 e8
        assert_eq!(eval.give_value_usd_e8, UsdE8(170_350_409_700));
        // Gross spread > $9.50
        assert!(eval.gross_spread_usd_e8 > UsdE8::from_cents(950));
        // Full unlock cost = ceil(0.0012 ETH * $1,447.13) + $0.05 + $0.05 = $1.736556 + $0.10 = $1.836556
        assert_eq!(eval.full_unlock_cost_usd_e8, UsdE8(183_655_600));
        assert_eq!(eval.amortized_unlock_fee_usd_e8, eval.full_unlock_cost_usd_e8);
        // Net profit > $6.00 even under worst-case single-order unlock!
        assert!(eval.net_profit_usd_e8 > UsdE8::from_cents(600));
        assert!(eval.net_edge_bps.0 >= 35);
        // Accounting identity holds exactly
        assert_eq!(
            eval.gross_spread_usd_e8.checked_sub(eval.total_cost_usd_e8).unwrap(),
            eval.net_profit_usd_e8
        );

        // Conservative rounding check: 1 wei of ETH proceeds floors to 0, while 1 wei of gate fee ceils to 1
        let dust_eval = evaluate_dln_order(&DlnOrderEvalInput {
            give_amount: RawAmount::from_u128(1_000_000_000), // $1,000 USDC
            give_decimals: 6,
            give_price_usd_e8: 100_000_000,
            take_amount: RawAmount::from_u128(1_000_000_000), // $1,000 USDC
            take_decimals: 6,
            take_price_usd_e8: 100_000_000,
            dst_gas_cost_usd_e8: UsdE8::ZERO,
            cex_hedge_bps: 0,
            gate_fix_fee_wei: Wei(1),
            unlock_execution_fee_wei: Wei::ZERO,
            dst_native_price_usd_e8: 150_000_000_000,
            unlock_gas_cost_usd_e8: UsdE8::ZERO,
            claim_gas_cost_usd_e8: UsdE8::ZERO,
            unlock_batch_target: 10,
            rebalance_reserve_bps: 0,
        })
        .unwrap();
        assert_eq!(dust_eval.amortized_unlock_fee_usd_e8, UsdE8(1));
        assert_eq!(dust_eval.net_profit_usd_e8, UsdE8(-1));

        // batch_target = 0 or > 50 fails loudly
        assert_eq!(
            evaluate_dln_order(&DlnOrderEvalInput {
                give_amount: RawAmount::from_u128(1_000_000_000),
                give_decimals: 6,
                give_price_usd_e8: 100_000_000,
                take_amount: RawAmount::from_u128(990_000_000),
                take_decimals: 6,
                take_price_usd_e8: 100_000_000,
                dst_gas_cost_usd_e8: UsdE8::ZERO,
                cex_hedge_bps: 0,
                gate_fix_fee_wei: Wei::ZERO,
                unlock_execution_fee_wei: Wei::ZERO,
                dst_native_price_usd_e8: 100_000_000,
                unlock_gas_cost_usd_e8: UsdE8::ZERO,
                claim_gas_cost_usd_e8: UsdE8::ZERO,
                unlock_batch_target: 0,
                rebalance_reserve_bps: 0,
            }),
            Err(MathError::DivisionByZero)
        );
    }

    #[test]
    fn chain_mapping_and_gate_addresses_cover_all_six_phase1_chains() {
        for chain in DLN_PHASE1_CHAINS {
            let dln_id = chain_to_dln_chain_id(chain).unwrap();
            assert_eq!(dln_chain_id_to_chain(dln_id), Some(chain));
            assert!(debridge_gate_address(chain).is_some());
            assert!(default_gate_fixed_native_fee(chain).is_some());
        }
        assert_eq!(
            debridge_gate_address(ChainId::Base),
            Some(DEBRIDGE_GATE_BASE_ADDRESS)
        );
        assert_eq!(
            debridge_gate_address(ChainId::Arbitrum),
            Some(DEBRIDGE_GATE_UNIVERSAL_ADDRESS)
        );
        assert_eq!(
            chain_to_dln_chain_id(ChainId::HyperEvm),
            Some(DLN_HYPEREVM_CHAIN_ID)
        );
        // Native EVM chain ID 999 MUST NOT alias DLN HyperEVM ID 100_000_022!
        assert_eq!(dln_chain_id_to_chain(999), None);
        assert_eq!(dln_chain_id_to_chain(7565164), None); // Solana rejected in pure-EVM Phase 1
    }
}
