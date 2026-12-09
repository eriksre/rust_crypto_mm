pub mod gate;
pub mod guarded;
pub mod lighter;
pub mod paper;
mod ws_util;

pub use gate::{
    GATE_DEFAULT_REST_BASE, GATE_DEFAULT_SETTLE, GATE_DEFAULT_WS_BASE, GateConfig,
    GateContractMeta, GateCredentials, GateExecutionGateway, GateOrderParam, GateRestOpenOrder,
    GateRestPosition, GateWsErrorDetail, GateWsIncomingFrame, base_qty_to_gate_contracts,
    build_gate_cancel_ids_payload, build_gate_login_payload, build_gate_order_batch_payload,
    build_gate_orders_subscribe_payload, build_gate_usertrades_subscribe_payload,
    format_gate_client_order_id, gate_tif_str, hmac_sha512_hex, is_gate_post_only_reject,
    parse_gate_client_order_id, sha512_hex, sign_gate_rest, sign_gate_ws_login, sign_gate_ws_order,
    sign_gate_ws_subscribe, symbol_to_gate_contract, validate_gate_ws_response,
};
pub use guarded::RiskGuardedGateway;
pub use lighter::{
    LIGHTER_DEFAULT_REST_BASE, LIGHTER_DEFAULT_WS_URL, LIGHTER_MAINNET_CHAIN_ID,
    LIGHTER_ORDER_EXPIRY_DEFAULT, LIGHTER_RATE_LIMIT_CODE, LIGHTER_TX_TYPE_CANCEL_ORDER,
    LIGHTER_TX_TYPE_CREATE_ORDER, LighterAccountPosition, LighterAccountTx, LighterActiveOrder,
    LighterApiKey, LighterCancelOrderSignReq, LighterConfig, LighterCreateOrderSignReq,
    LighterExecutionGateway, LighterMarketMeta, LighterNativeSigner, LighterSendTxBatchData,
    LighterSendTxBatchMsg, LighterSigner, LighterTxOutcome, NonceBatchLease, NonceManager,
    SendTxRateLimiter, SignedLighterTx, build_sendtxbatch_msg, default_signer_library_filename,
    is_lighter_nonce_error, is_lighter_quota_error, parse_account_tx_outcome,
    resolve_signer_library_path, scale_price_from_e8, scale_size_from_e8,
    validate_signer_binary_magic,
};
pub use paper::{PaperGateway, compute_fee_e8};
