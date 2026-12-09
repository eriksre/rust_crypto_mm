//! Protocol-specific ABI bindings and pure-Rust math extension seam.
//!
//! Wave 3B strategy builders add isolated protocol files here with zero merge conflicts:
//! - `hyperliquid.rs` (Hyperliquid L1 phantom-agent EIP-712 action codec)
//! - `lending.rs` (Morpho Blue, HyperLend, Euler v2)
//! - `erc4626_pendle.rs` (ERC-4626 Silo cooldown, Pendle v2 PT/SY)
//! - `dln.rs` (deBridge DLN Source/Destination/Gate)

pub mod erc4626_pendle;
pub mod hyperliquid;
pub mod lending;
