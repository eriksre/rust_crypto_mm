use std::fmt;

use alloy_consensus::{SignableTransaction, TxEip1559};
use alloy_primitives::{Address, B256, Bytes, Signature, U256, keccak256};
use alloy_sol_types::{Eip712Domain, SolStruct};
use k256::ecdsa::SigningKey;
use thiserror::Error;
use zeroize::Zeroizing;

#[derive(Debug, Error)]
pub enum SignerError {
    #[error("required private key env var '{env_var}' is missing or empty")]
    MissingEnvVar { env_var: String },
    #[error("invalid hex private key in '{source_label}': {reason}")]
    InvalidKeyFormat {
        source_label: String,
        reason: String,
    },
    #[error("invalid secp256k1 private key in '{source_label}'")]
    InvalidSecp256k1Key { source_label: String },
    #[error("derived wallet address {actual} does not match expected_wallet_address {expected}")]
    AddressMismatch { expected: Address, actual: Address },
    #[error("ECDSA signing failed: {0}")]
    SigningFailed(String),
}

/// Signed EIP-1559 raw transaction payload ready for `eth_sendRawTransaction`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedEip1559Tx {
    pub from: Address,
    pub tx_hash: B256,
    /// EIP-2718 typed transaction bytes (`0x02 || rlp([chainId, nonce, ..., v, r, s])`).
    pub raw_tx: Bytes,
}

/// Pure-Rust secp256k1 EVM signer backed by `k256` + `alloy-consensus`.
///
/// Security invariants:
/// - Key bytes are wrapped in [`Zeroizing`] and wiped on drop.
/// - [`fmt::Debug`] redacts key material unconditionally (`[REDACTED]`).
/// - [`LocalEvmSigner::from_env`] loads strictly from an environment variable and optionally
///   enforces `expected_wallet_address` so misconfigured keys fail loudly at startup.
pub struct LocalEvmSigner {
    key_bytes: Zeroizing<[u8; 32]>,
    address: Address,
}

impl fmt::Debug for LocalEvmSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LocalEvmSigner")
            .field("address", &self.address)
            .field("key", &"[REDACTED]")
            .finish()
    }
}

impl LocalEvmSigner {
    /// Loads a 32-byte hex private key strictly from environment variable `env_var_name`.
    /// Never includes secret bytes in any returned error message.
    pub fn from_env(
        env_var_name: &str,
        expected_wallet_address: Option<Address>,
    ) -> Result<Self, SignerError> {
        let raw = Zeroizing::new(std::env::var(env_var_name).map_err(|_| {
            SignerError::MissingEnvVar {
                env_var: env_var_name.to_string(),
            }
        })?);
        if raw.trim().is_empty() {
            return Err(SignerError::MissingEnvVar {
                env_var: env_var_name.to_string(),
            });
        }
        Self::from_hex_inner(raw.as_str(), env_var_name, expected_wallet_address)
    }

    /// Parses a 32-byte hex private key directly (intended for deterministic test vectors).
    pub fn from_hex_key(
        hex_key: &str,
        expected_wallet_address: Option<Address>,
    ) -> Result<Self, SignerError> {
        Self::from_hex_inner(hex_key, "hex_input", expected_wallet_address)
    }

    fn from_hex_inner(
        hex_key: &str,
        source_label: &str,
        expected_wallet_address: Option<Address>,
    ) -> Result<Self, SignerError> {
        let trimmed = hex_key.trim();
        let stripped = trimmed
            .strip_prefix("0x")
            .or_else(|| trimmed.strip_prefix("0X"))
            .unwrap_or(trimmed);
        let decoded = Zeroizing::new(hex::decode(stripped).map_err(|_| {
            SignerError::InvalidKeyFormat {
                source_label: source_label.to_string(),
                reason: "not valid hexadecimal".to_string(),
            }
        })?);
        if decoded.len() != 32 {
            return Err(SignerError::InvalidKeyFormat {
                source_label: source_label.to_string(),
                reason: format!("expected 32 bytes, got {}", decoded.len()),
            });
        }
        let mut key_bytes = Zeroizing::new([0u8; 32]);
        key_bytes.copy_from_slice(&decoded);

        let signing_key =
            SigningKey::from_bytes((&*key_bytes).into()).map_err(|_| {
                SignerError::InvalidSecp256k1Key {
                    source_label: source_label.to_string(),
                }
            })?;
        let address = derive_eth_address(&signing_key);

        if let Some(expected) = expected_wallet_address
            && address != expected
        {
            return Err(SignerError::AddressMismatch {
                expected,
                actual: address,
            });
        }

        Ok(Self { key_bytes, address })
    }

    #[inline]
    pub fn address(&self) -> Address {
        self.address
    }

    fn signing_key(&self) -> Result<SigningKey, SignerError> {
        SigningKey::from_bytes((&*self.key_bytes).into()).map_err(|_| {
            SignerError::InvalidSecp256k1Key {
                source_label: "in-memory".to_string(),
            }
        })
    }

    /// Signs a 32-byte pre-hashed digest using RFC 6979 deterministic ECDSA with EIP-2 low-S.
    pub fn sign_hash(&self, digest: B256) -> Result<Signature, SignerError> {
        let sk = self.signing_key()?;
        let (sig, recid) = sk
            .sign_prehash_recoverable(digest.as_slice())
            .map_err(|e| SignerError::SigningFailed(e.to_string()))?;

        // Enforce EIP-2 low-S normalization (flipping recovery parity if s was normalized).
        let (norm_sig, flipped) = match sig.normalize_s() {
            Some(s) => (s, true),
            None => (sig, false),
        };
        let y_parity = recid.is_y_odd() ^ flipped;
        let bytes = norm_sig.to_bytes();
        let r = U256::from_be_slice(&bytes[0..32]);
        let s = U256::from_be_slice(&bytes[32..64]);
        Ok(Signature::new(r, s, y_parity))
    }

    /// Signs an EIP-1559 transaction and returns the EIP-2718 encoded raw tx bytes + tx hash.
    pub fn sign_eip1559(&self, tx: TxEip1559) -> Result<SignedEip1559Tx, SignerError> {
        let sighash = tx.signature_hash();
        let sig = self.sign_hash(sighash)?;
        let signed = tx.into_signed(sig);
        let tx_hash = *signed.hash();
        let mut raw = Vec::with_capacity(signed.eip2718_encoded_length());
        signed.eip2718_encode(&mut raw);
        Ok(SignedEip1559Tx {
            from: self.address,
            tx_hash,
            raw_tx: Bytes::from(raw),
        })
    }

    /// Computes EIP-712 signing hash for a typed `sol!` struct and signs it.
    pub fn sign_eip712_struct<T: SolStruct>(
        &self,
        domain: &Eip712Domain,
        value: &T,
    ) -> Result<(B256, Signature), SignerError> {
        let digest = value.eip712_signing_hash(domain);
        let sig = self.sign_hash(digest)?;
        Ok((digest, sig))
    }

    /// Signs a pre-computed EIP-712 digest (`keccak256("\x19\x01" || domainSeparator || structHash)`).
    pub fn sign_eip712_digest(&self, digest: B256) -> Result<Signature, SignerError> {
        self.sign_hash(digest)
    }
}

fn derive_eth_address(sk: &SigningKey) -> Address {
    let vk = sk.verifying_key();
    let encoded = vk.to_encoded_point(false);
    let pubkey_bytes = encoded.as_bytes();
    // Skip leading 0x04 uncompressed prefix byte.
    let hash = keccak256(&pubkey_bytes[1..]);
    Address::from_slice(&hash[12..32])
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Signed;
    use alloy_primitives::{TxKind, address, b256};
    use alloy_sol_types::sol;

    // Standard Hardhat / Anvil well-known public test key #0 (NEVER a real secret).
    const TEST_KEY_0: &str = "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80";
    const TEST_ADDR_0: Address = address!("0xf39Fd6e51aad88F6F4ce6aB8827279cffFb92266");

    #[test]
    fn derives_known_address_validates_mismatch_and_redacts_debug() {
        let signer = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap();
        assert_eq!(signer.address(), TEST_ADDR_0);

        let dbg = format!("{signer:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("ac0974bec39a"));

        let wrong_addr = address!("0x0000000000000000000000000000000000000001");
        let err = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(wrong_addr)).unwrap_err();
        assert!(matches!(err, SignerError::AddressMismatch { .. }));
        assert!(!err.to_string().contains("ac0974bec39a"));
    }

    #[test]
    fn signs_eip1559_and_recovers_exact_sender_and_type_prefix() {
        let signer = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap();
        let tx = TxEip1559 {
            chain_id: 999,
            nonce: 7,
            gas_limit: 210_000,
            max_fee_per_gas: 20_000_000_000,
            max_priority_fee_per_gas: 1_000_000_000,
            to: TxKind::Call(address!("0x68e37dE8d93d3496ae143F2E900490f6280C57cD")),
            value: U256::from(0u64),
            input: Bytes::from_static(&[0xd8, 0xea, 0xbc, 0xb8]),
            access_list: Default::default(),
        };
        let expected_sighash = tx.signature_hash();
        let signed = signer.sign_eip1559(tx).unwrap();

        // EIP-1559 envelope begins with type byte 0x02 and tx_hash == keccak256(raw_tx)
        assert_eq!(signed.raw_tx.first().copied(), Some(0x02));
        assert_eq!(signed.tx_hash, keccak256(&signed.raw_tx));

        // Decode EIP-2718 signed tx and recover sender directly from signature
        let decoded = Signed::<TxEip1559>::eip2718_decode(&mut signed.raw_tx.as_ref())
            .expect("valid EIP-2718 signed EIP-1559 tx");
        assert_eq!(*decoded.hash(), signed.tx_hash);
        let recovered = decoded
            .signature()
            .recover_address_from_prehash(&expected_sighash)
            .unwrap();
        assert_eq!(recovered, TEST_ADDR_0);
    }

    #[test]
    fn signs_eip712_known_vector_and_recovers_exact_signer() {
        sol! {
            struct Mail {
                address from;
                address to;
                string contents;
            }
        }
        let domain = Eip712Domain {
            name: Some("Ether Mail".into()),
            version: Some("1".into()),
            chain_id: Some(U256::from(1u64)),
            verifying_contract: Some(address!("0xCcCCccccCCCCcCCCCCCcCcCccCcCCCcCcccccccC")),
            salt: None,
        };
        let mail = Mail {
            from: TEST_ADDR_0,
            to: address!("0xbBbBBBBbbBBBbbbBbbBbbbbBBbBbbbbBbBbbBBbB"),
            contents: "Hello, DeFi!".to_string(),
        };

        let signer = LocalEvmSigner::from_hex_key(TEST_KEY_0, Some(TEST_ADDR_0)).unwrap();
        let (digest, sig) = signer.sign_eip712_struct(&domain, &mail).unwrap();
        assert_ne!(digest, b256!("0x0000000000000000000000000000000000000000000000000000000000000000"));
        let recovered = sig.recover_address_from_prehash(&digest).unwrap();
        assert_eq!(recovered, TEST_ADDR_0);
    }
}
