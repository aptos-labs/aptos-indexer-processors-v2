// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

//! MultiKey accounts in the account restoration processor, from MultiKey
//! signatures and from `KeyRotationToPublicKey` events.

mod limits_tests;
mod parity_tests;
mod zero_bitmap_tests;

use super::ml_dsa_44_tests::vector_bytes;
use aptos_indexer_processor_sdk::aptos_protos::{
    transaction::v1::{
        AccountSignature, AnyPublicKey, Ed25519Signature, EntryFunctionPayload, Event,
        IndexedSignature, MoveStructTag, MultiKeySignature, Signature, SingleSender, Transaction,
        TransactionInfo, TransactionPayload, UserTransaction, UserTransactionRequest,
        WriteResource, WriteSetChange, account_signature, any_public_key::Type, signature,
        transaction::TxnData, transaction_payload, write_set_change,
    },
    util::timestamp::Timestamp,
};
use processor::{
    processors::account_restoration::account_restoration_models::{
        account_restoration_utils::KeyRotationToPublicKeyEvent,
        public_key_auth_keys::PublicKeyAuthKeyHelper,
    },
    utils::counters::ACCOUNT_RESTORATION_MULTI_KEYS_SKIPPED_TOTAL,
};
use serde_json::json;

/// The account in the transactions below. Its auth key is not checked.
pub(super) const ACCOUNT: &str =
    "0x00000000000000000000000000000000000000000000000000000000000000a1";
pub(super) const NEW_AUTH_KEY: &str =
    "0x00000000000000000000000000000000000000000000000000000000000000b2";

// aptos-core types/test_vectors/ml_dsa_44_signed_txn_vectors.json.
const ED25519: &str = "2543b92ff1095511476adc8369db6ddc933665a11978dda1404ee1066ca9559d";
// Mainnet transaction 2200077800.
const SECP256K1_ECDSA: &str = concat!(
    "042f9041a53413f15777a369d4751e20d5009ef32b6625ab2cd41f97f2da49d842",
    "70a054f1b9c84d6961cc1f3d47d461c50005bfb26a82c358caa967000b81104c",
);
// Mainnet transaction 551057865.
const SECP256R1_ECDSA: &str = concat!(
    "0402dd47683d0a908249f0da345f3d15b4b329bb8310540e8918beb98e7f275872",
    "0bcdcbadb01d43b079140bcd6e56c95966dbb6f780d82974f26b41c543118f77",
);
// Mainnet transaction 1803170308: the BCS of `iss_val` and `idc`.
const KEYLESS: &str = concat!(
    "1b68747470733a2f2f6163636f756e74732e676f6f676c652e636f6d",
    "20a3d1b2af18bbb379a4721dcaa557b8c2bde7a95e08108f83e9e37a23622a3f2a",
);
// A JWK address, followed by the keyless key above.
const FEDERATED_KEYLESS_JWK_ADDR: &str =
    "00000000000000000000000000000000000000000000000000000000000000c3";
// The `slh_dsa` localnet capture.
const SLH_DSA_SHA2_128S: &str = "222222222222222222222222222222220fd2c19fce993fa6d5c9884433ad85fa";

pub(super) fn any_public_key(key_type: Type, public_key: Vec<u8>) -> AnyPublicKey {
    AnyPublicKey {
        r#type: key_type as i32,
        public_key,
    }
}

/// One key of each `AnyPublicKey` variant, in aptos-core's variant order.
pub(super) fn one_key_of_each_type() -> Vec<AnyPublicKey> {
    let federated_keyless = format!("{FEDERATED_KEYLESS_JWK_ADDR}{KEYLESS}");
    [
        (Type::Ed25519, ED25519),
        (Type::Secp256k1Ecdsa, SECP256K1_ECDSA),
        (Type::Secp256r1Ecdsa, SECP256R1_ECDSA),
        (Type::Keyless, KEYLESS),
        (Type::FederatedKeyless, &federated_keyless),
        (Type::SlhDsaSha2128s, SLH_DSA_SHA2_128S),
    ]
    .into_iter()
    .map(|(key_type, key)| any_public_key(key_type, hex::decode(key).unwrap()))
    .chain([ml_dsa_44_key()])
    .collect()
}

pub(super) fn ml_dsa_44_key() -> AnyPublicKey {
    any_public_key(Type::MlDsa44, vector_bytes("/keys/ml_dsa_public_key_hex"))
}

/// `count` distinct ML-DSA-44 keys, the longest key type.
pub(super) fn ml_dsa_44_keys(count: u8) -> Vec<AnyPublicKey> {
    (0..count)
        .map(|i| any_public_key(Type::MlDsa44, vec![i; 1312]))
        .collect()
}

/// The BCS of a MultiKey of `ml_dsa_44_keys(count)`, written out so that it
/// can break the MultiKey rules: the key count (one ULEB128 byte below 128),
/// then each key's `AnyPublicKey` variant, its length 1312 in ULEB128, and its
/// bytes, then `signatures_required`.
pub(super) fn ml_dsa_44_multi_key_bcs(count: u8, signatures_required: u8) -> Vec<u8> {
    let mut bytes = vec![count];
    for i in 0..count {
        bytes.extend([6, 0xA0, 0x0A]);
        bytes.extend([i; 1312]);
    }
    bytes.push(signatures_required);
    bytes
}

/// A MultiKey signature by the keys at `signers`. The signatures themselves
/// are not read.
pub(super) fn multi_key_signature(
    public_keys: Vec<AnyPublicKey>,
    signatures_required: u32,
    signers: &[u32],
) -> Signature {
    let signatures = signers
        .iter()
        .map(|&index| IndexedSignature {
            index,
            signature: None,
        })
        .collect();
    let sender = AccountSignature {
        r#type: account_signature::Type::MultiKey as i32,
        signature: Some(account_signature::Signature::MultiKeySignature(
            MultiKeySignature {
                public_keys,
                signatures,
                signatures_required,
            },
        )),
    };
    Signature {
        r#type: signature::Type::SingleSender as i32,
        signature: Some(signature::Signature::SingleSender(SingleSender {
            sender: Some(sender),
        })),
    }
}

/// An Ed25519 signature, such as an account's before it rotates to a
/// MultiKey. Its bytes are not read.
pub(super) fn ed25519_signature() -> Signature {
    Signature {
        r#type: signature::Type::Ed25519 as i32,
        signature: Some(signature::Signature::Ed25519(Ed25519Signature::default())),
    }
}

/// What the signature path builds for a MultiKey signature.
pub(super) fn from_signature(
    public_keys: Vec<AnyPublicKey>,
    signatures_required: u32,
    signers: &[u32],
) -> Option<PublicKeyAuthKeyHelper> {
    let signature = multi_key_signature(public_keys, signatures_required, signers);
    PublicKeyAuthKeyHelper::get_multi_key_from_signature(&signature, 1)
}

/// What the rotation event path builds for a MultiKey's BCS.
pub(super) fn from_rotation_event(
    multi_key_bcs: Vec<u8>,
    verified_public_key_bit_map: [u8; 4],
) -> Option<PublicKeyAuthKeyHelper> {
    let event = KeyRotationToPublicKeyEvent {
        public_key: multi_key_bcs,
        public_key_scheme: 3,
        verified_public_key_bit_map: verified_public_key_bit_map.to_vec(),
        old_auth_key: vec![],
        new_auth_key: vec![],
    };
    PublicKeyAuthKeyHelper::create_helper_from_key_rotation_event(&event, 1)
}

pub(super) fn account_public_key_bytes(helper: &PublicKeyAuthKeyHelper) -> Vec<u8> {
    hex::decode(helper.account_public_key.strip_prefix("0x").unwrap()).unwrap()
}

/// `(public_key, public_key_type, is_public_key_used)` of each indexed key.
pub(super) fn indexed_keys(helper: &PublicKeyAuthKeyHelper) -> Vec<(String, String, bool)> {
    helper
        .keys
        .iter()
        .map(|key| {
            (
                key.public_key.clone(),
                key.public_key_type.clone(),
                key.is_public_key_used,
            )
        })
        .collect()
}

/// A successful user transaction from `ACCOUNT` that leaves its auth key at
/// `auth_key`.
pub(super) fn user_transaction(
    version: u64,
    signature: Signature,
    entry_function: &str,
    events: Vec<Event>,
    auth_key: &str,
) -> Transaction {
    let request = UserTransactionRequest {
        sender: ACCOUNT.to_string(),
        expiration_timestamp_secs: Some(Timestamp::default()),
        payload: Some(entry_function_payload(entry_function)),
        signature: Some(signature),
        ..Default::default()
    };
    Transaction {
        version,
        timestamp: Some(Timestamp::default()),
        info: Some(TransactionInfo {
            success: true,
            changes: vec![account_write(auth_key)],
            ..Default::default()
        }),
        txn_data: Some(TxnData::User(UserTransaction {
            request: Some(request),
            events,
        })),
        ..Default::default()
    }
}

/// The `KeyRotationToPublicKey` event that `account.move` emits.
pub(super) fn key_rotation_event(
    verified_public_key_bit_map: &str,
    public_key_scheme: u8,
    public_key: &[u8],
) -> Event {
    let data = json!({
        "account": ACCOUNT,
        "verified_public_key_bit_map": verified_public_key_bit_map,
        "public_key_scheme": public_key_scheme,
        "public_key": format!("0x{}", hex::encode(public_key)),
        "old_auth_key": ACCOUNT,
        "new_auth_key": NEW_AUTH_KEY,
    });
    Event {
        type_str: "0x1::account::KeyRotationToPublicKey".to_string(),
        data: data.to_string(),
        ..Default::default()
    }
}

fn entry_function_payload(entry_function: &str) -> TransactionPayload {
    TransactionPayload {
        r#type: transaction_payload::Type::EntryFunctionPayload as i32,
        payload: Some(transaction_payload::Payload::EntryFunctionPayload(
            EntryFunctionPayload {
                entry_function_id_str: entry_function.to_string(),
                ..Default::default()
            },
        )),
        ..Default::default()
    }
}

fn account_write(auth_key: &str) -> WriteSetChange {
    WriteSetChange {
        r#type: write_set_change::Type::WriteResource as i32,
        change: Some(write_set_change::Change::WriteResource(WriteResource {
            address: ACCOUNT.to_string(),
            r#type: Some(MoveStructTag {
                address: "0x1".to_string(),
                module: "account".to_string(),
                name: "Account".to_string(),
                generic_type_params: vec![],
            }),
            data: json!({ "authentication_key": auth_key }).to_string(),
            ..Default::default()
        })),
    }
}

/// The skip counter for one reason on both paths, read when a test starts.
pub(super) struct SkipCounter {
    reason: &'static str,
    signature: u64,
    rotation_event: u64,
}

impl SkipCounter {
    pub(super) fn new(reason: &'static str) -> Self {
        Self {
            reason,
            signature: Self::read("signature", reason),
            rotation_event: Self::read("rotation_event", reason),
        }
    }

    /// Other tests skip MultiKeys concurrently, so this checks that the
    /// counter grew by at least the test's own skips.
    pub(super) fn assert_counted(&self, signature: u64, rotation_event: u64) {
        assert!(Self::read("signature", self.reason) >= self.signature + signature);
        assert!(Self::read("rotation_event", self.reason) >= self.rotation_event + rotation_event);
    }

    fn read(source: &str, reason: &str) -> u64 {
        ACCOUNT_RESTORATION_MULTI_KEYS_SKIPPED_TOTAL
            .with_label_values(&[source, reason])
            .get()
    }
}
