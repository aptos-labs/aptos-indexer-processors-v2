// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! The MultiKey an account's auth key commits to. Wallets deserialize its
//! BCS from `public_key_auth_keys.account_public_key` to recover the account,
//! so both the signature path and the rotation event path encode it here.
//!
//! Ideally we would use aptos-types, but there is a blocking incompatible
//! dependency, so these types mirror aptos-core's.

use crate::utils::counters::ACCOUNT_RESTORATION_MULTI_KEYS_SKIPPED_TOTAL;
use aptos_indexer_processor_sdk::aptos_protos::transaction::v1::{
    AnyPublicKey, any_public_key::Type as AnyPublicKeyEnum,
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

/// aptos-core's `MAX_NUM_OF_SIGS`, which also caps the keys in a MultiKey.
const MAX_NUM_OF_KEYS: usize = 32;

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct MultiKey {
    pub public_keys: Vec<AnyPublicKeyStruct>,
    pub signatures_required: u8,
}

/// aptos-core's `AnyPublicKey`. BCS encodes a variant by its index, so the
/// variants must stay in core's order.
#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub enum AnyPublicKeyStruct {
    Ed25519 {
        public_key: Vec<u8>,
    },
    Secp256k1Ecdsa {
        public_key: Vec<u8>,
    },
    Secp256r1Ecdsa {
        public_key: Vec<u8>,
    },
    Keyless {
        public_key: KeylessPublicKey,
    },
    FederatedKeyless {
        public_key: FederatedKeylessPublicKey,
    },
    SlhDsaSha2128s {
        public_key: Vec<u8>,
    },
    MlDsa44 {
        public_key: Vec<u8>,
    },
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct KeylessPublicKey {
    pub iss_val: String,
    pub idc: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct FederatedKeylessPublicKey {
    pub jwk_addr: [u8; 32],
    pub pk: KeylessPublicKey,
}

/// Why a MultiKey is not indexed.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvalidMultiKey {
    /// A key type this build's protos do not know.
    UnknownKeyType,
    /// A key that is not a well-formed key of its type.
    InvalidKey,
    /// Fewer than 1 or more than 32 keys.
    KeyCount,
    /// `signatures_required` is 0 or more than the number of keys.
    SignaturesRequired,
    /// Bytes that do not decode as a MultiKey.
    InvalidBcs,
}

impl InvalidMultiKey {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::UnknownKeyType => "unknown_key_type",
            Self::InvalidKey => "invalid_key",
            Self::KeyCount => "key_count",
            Self::SignaturesRequired => "signatures_required",
            Self::InvalidBcs => "invalid_bcs",
        }
    }

    /// Logs and counts a MultiKey that is not indexed. Its account cannot be
    /// recovered through `public_key_auth_keys`. `source` is where the
    /// MultiKey came from: `signature` or `rotation_event`.
    pub fn record(self, source: &str, transaction_version: i64) {
        let reason = self.as_str();
        tracing::warn!(transaction_version, source, reason, "MultiKey not indexed");
        ACCOUNT_RESTORATION_MULTI_KEYS_SKIPPED_TOTAL
            .with_label_values(&[source, reason])
            .inc();
    }
}

impl MultiKey {
    /// The MultiKey of a MultiKey signature, from its proto keys.
    pub fn from_proto(
        public_keys: &[AnyPublicKey],
        signatures_required: u32,
    ) -> Result<Self, InvalidMultiKey> {
        let public_keys = public_keys
            .iter()
            .map(AnyPublicKeyStruct::from_proto)
            .collect::<Result<_, _>>()?;
        let signatures_required =
            u8::try_from(signatures_required).map_err(|_| InvalidMultiKey::SignaturesRequired)?;
        Self {
            public_keys,
            signatures_required,
        }
        .validated()
    }

    /// The MultiKey in BCS bytes, such as a `KeyRotationToPublicKey` event's.
    pub fn from_bcs(bytes: &[u8]) -> Result<Self, InvalidMultiKey> {
        let multi_key: Self = bcs::from_bytes(bytes).map_err(|_| InvalidMultiKey::InvalidBcs)?;
        multi_key.validated()
    }

    /// `0x`-prefixed hex of the BCS encoding.
    pub fn to_hex(&self) -> String {
        let bytes = bcs::to_bytes(self).expect("MultiKey serializes to BCS");
        format!("0x{}", hex::encode(bytes))
    }

    /// The checks of aptos-core's `MultiKey::new`, plus each key's length.
    fn validated(self) -> Result<Self, InvalidMultiKey> {
        let num_keys = self.public_keys.len();
        if num_keys == 0 || num_keys > MAX_NUM_OF_KEYS {
            return Err(InvalidMultiKey::KeyCount);
        }
        let signatures_required = usize::from(self.signatures_required);
        if signatures_required == 0 || signatures_required > num_keys {
            return Err(InvalidMultiKey::SignaturesRequired);
        }
        if !self
            .public_keys
            .iter()
            .all(AnyPublicKeyStruct::has_valid_length)
        {
            return Err(InvalidMultiKey::InvalidKey);
        }
        Ok(self)
    }
}

impl AnyPublicKeyStruct {
    /// The key from its proto. Fixed-size keys carry their raw bytes, and
    /// keyless keys the BCS of their struct.
    fn from_proto(key: &AnyPublicKey) -> Result<Self, InvalidMultiKey> {
        let public_key = key.public_key.clone();
        let key_type =
            AnyPublicKeyEnum::try_from(key.r#type).map_err(|_| InvalidMultiKey::UnknownKeyType)?;
        Ok(match key_type {
            AnyPublicKeyEnum::Ed25519 => Self::Ed25519 { public_key },
            AnyPublicKeyEnum::Secp256k1Ecdsa => Self::Secp256k1Ecdsa { public_key },
            AnyPublicKeyEnum::Secp256r1Ecdsa => Self::Secp256r1Ecdsa { public_key },
            AnyPublicKeyEnum::Keyless => Self::Keyless {
                public_key: decode_key(&public_key)?,
            },
            AnyPublicKeyEnum::FederatedKeyless => Self::FederatedKeyless {
                public_key: decode_key(&public_key)?,
            },
            AnyPublicKeyEnum::SlhDsaSha2128s => Self::SlhDsaSha2128s { public_key },
            AnyPublicKeyEnum::MlDsa44 => Self::MlDsa44 { public_key },
            AnyPublicKeyEnum::Unspecified => return Err(InvalidMultiKey::UnknownKeyType),
        })
    }

    /// Whether a fixed-size key has aptos-crypto's `PUBLIC_KEY_LENGTH` for
    /// its scheme. Keyless keys have no fixed size.
    fn has_valid_length(&self) -> bool {
        match self {
            Self::Ed25519 { public_key } | Self::SlhDsaSha2128s { public_key } => {
                public_key.len() == 32
            },
            Self::Secp256k1Ecdsa { public_key } | Self::Secp256r1Ecdsa { public_key } => {
                public_key.len() == 65
            },
            Self::MlDsa44 { public_key } => public_key.len() == 1312,
            Self::Keyless { .. } | Self::FederatedKeyless { .. } => true,
        }
    }

    /// The key without its variant: the raw bytes of a fixed-size key, or
    /// the BCS of a keyless key, as `0x`-prefixed hex.
    pub fn to_string_without_variant(&self) -> String {
        let bytes = match self {
            Self::Ed25519 { public_key }
            | Self::Secp256k1Ecdsa { public_key }
            | Self::Secp256r1Ecdsa { public_key }
            | Self::SlhDsaSha2128s { public_key }
            | Self::MlDsa44 { public_key } => public_key.clone(),
            Self::Keyless { public_key } => bcs::to_bytes(public_key).unwrap(),
            Self::FederatedKeyless { public_key } => bcs::to_bytes(public_key).unwrap(),
        };
        format!("0x{}", hex::encode(bytes))
    }

    pub fn get_public_key_type(&self) -> String {
        match self {
            Self::Ed25519 { .. } => "ed25519",
            Self::Secp256k1Ecdsa { .. } => "secp256k1_ecdsa",
            Self::Secp256r1Ecdsa { .. } => "secp256r1_ecdsa",
            Self::Keyless { .. } => "keyless",
            Self::FederatedKeyless { .. } => "federated_keyless",
            Self::SlhDsaSha2128s { .. } => "slh_dsa_sha2_128s",
            Self::MlDsa44 { .. } => "ml_dsa_44",
        }
        .to_string()
    }
}

fn decode_key<T: DeserializeOwned>(bytes: &[u8]) -> Result<T, InvalidMultiKey> {
    bcs::from_bytes(bytes).map_err(|_| InvalidMultiKey::InvalidKey)
}
