//! Compile-time Solidity ABI bindings (`sol!`), exact pure-Rust `U256`/`I256` AMM & gas math,
//! env-var-only `LocalEvmSigner` (EIP-1559 & EIP-712), and the `protocols` extension seam for
//! Wave 3B strategy builders.

pub mod abi;
pub mod math;
pub mod protocols;
pub mod signer;

pub use abi::{
    IAlgebraPool, IERC20, IMulticall3, IUniswapV2Pair, IUniswapV3Pool, MULTICALL3_ADDRESS,
};
pub use math::{
    PoolHop, UniV3SingleTickQuote, calculate_tx_gas_cost_usd_e8, calculate_tx_gas_cost_wei,
    effective_gas_price, quote_multi_hop, univ2_get_amount_out, univ2_get_amount_out_ppm,
    univ3_quote_exact_in_single_tick,
};
pub use signer::{LocalEvmSigner, SignedEip1559Tx, SignerError};
