// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use aptos_indexer_processor_sdk::aptos_protos::{
    transaction::v1::{
        AccountSignature, AnyPublicKey, AnySignature, Ed25519, IndexedSignature, MlDsa44,
        MoveStructTag, MultiKeySignature, Signature, SingleSender, Transaction, TransactionInfo,
        UserTransaction, UserTransactionRequest, WriteResource, WriteSetChange, account_signature,
        any_public_key, any_signature, signature, transaction::TxnData, write_set_change,
    },
    util::timestamp::Timestamp,
};
use processor::processors::{
    account_restoration::{
        account_restoration_models::{
            account_restoration_utils::KeyRotationToPublicKeyEvent,
            public_key_auth_keys::{PublicKeyAuthKeyHelper, public_key_hash},
        },
        account_restoration_processor_helpers::parse_account_restoration_models,
    },
    user_transaction::user_transaction_parse,
};
use serde_json::{Value, json};

// Copied from aptos-core types/test_vectors/ml_dsa_44_signed_txn_vectors.json
// at 01b697c702b96012b539208424b9f20e85104ad5. Its `multi_key` section is a
// 2-of-2 MultiKey of Ed25519 (index 0) and ML-DSA-44 (index 1).
const VECTORS: &str = include_str!("test_transactions/ml_dsa_44/ml_dsa_44_signed_txn_vectors.json");
const SCHEME: &str = "ml_dsa_44";
// `keys.multi_key_address` in the vectors: the MultiKey account and its auth key.
const MULTI_KEY_ADDRESS: &str =
    "0x5389dedb78862bd56dfab7458c2ce289d19273207526ac9408b570b995af4bcb";
// The migration's backfill expression,
// `encode(sha256(convert_to(public_key, 'UTF8')), 'hex')`, as Postgres 16
// evaluates it for the ML-DSA-44 key.
const ML_DSA_KEY_SQL_HASH: &str =
    "4ecaf00bea793189d7ffcce0da126f1b3be7af6689fb1db9e3cbc885f511fa68";

#[test]
fn public_key_hash_matches_migration_backfill() {
    let key = hex_vector("/keys/ml_dsa_public_key_hex");
    assert_eq!(public_key_hash(&key), ML_DSA_KEY_SQL_HASH);
}

#[test]
fn multikey_signature_records_ml_dsa_44_key() {
    let (_, signatures) = user_transaction_parse(vec![multi_key_transaction(1)]);
    let [ed25519, ml_dsa] = signatures.as_slice() else {
        panic!("expected two signatures")
    };
    assert_eq!(
        ed25519.public_key,
        hex_vector("/keys/ed25519_public_key_hex")
    );
    assert_eq!(ml_dsa.multi_sig_index, 1);
    assert_eq!(ml_dsa.public_key_indices, json!([0, 1]));
    assert_eq!(ml_dsa.public_key, hex_vector("/keys/ml_dsa_public_key_hex"));
    assert_eq!(ml_dsa.public_key_type.as_deref(), Some(SCHEME));
    assert_eq!(ml_dsa.any_signature_type.as_deref(), Some(SCHEME));
    assert_eq!(
        ml_dsa.signature,
        hex_vector("/multi_key/ml_dsa_signature_hex")
    );
}

#[test]
fn multikey_signer_indexes_ml_dsa_44_key() {
    let (auth_keys, keys) = parse_account_restoration_models(&vec![multi_key_transaction(1)]);
    let [auth_key] = auth_keys.as_slice() else {
        panic!("expected one auth key mapping")
    };
    assert_eq!(auth_key.account_address, MULTI_KEY_ADDRESS);
    assert_eq!(auth_key.auth_key, MULTI_KEY_ADDRESS);
    assert!(auth_key.is_auth_key_used);

    let ml_dsa_key = hex_vector("/keys/ml_dsa_public_key_hex");
    assert_eq!(keys.len(), 2);
    assert!(keys.iter().any(|key| key.public_key == ml_dsa_key
        && key.public_key_type == SCHEME
        && key.public_key_hash == ML_DSA_KEY_SQL_HASH));
    for key in keys {
        assert_eq!(key.auth_key, MULTI_KEY_ADDRESS);
        assert_eq!(
            key.account_public_key,
            hex_vector("/multi_key/multi_key_bcs_hex")
        );
        assert!(key.is_public_key_used);
    }
}

#[test]
fn rotation_event_decodes_ml_dsa_44_multikey() {
    let mut event: KeyRotationToPublicKeyEvent = serde_json::from_value(json!({
        "public_key": hex_vector("/multi_key/multi_key_bcs_hex"),
        "public_key_scheme": 3,
        "verified_public_key_bit_map": "0xc0000000",
        "old_auth_key": "0x",
        "new_auth_key": MULTI_KEY_ADDRESS,
    }))
    .unwrap();
    let helper = PublicKeyAuthKeyHelper::create_helper_from_key_rotation_event(&event, 1).unwrap();
    assert_eq!(
        helper.account_public_key,
        hex_vector("/multi_key/multi_key_bcs_hex")
    );
    let [ed25519, ml_dsa] = helper.keys.as_slice() else {
        panic!("expected two keys")
    };
    assert_eq!(
        ed25519.public_key,
        hex_vector("/keys/ed25519_public_key_hex")
    );
    assert_eq!(ed25519.public_key_type, "ed25519");
    assert_eq!(ml_dsa.public_key, hex_vector("/keys/ml_dsa_public_key_hex"));
    assert_eq!(ml_dsa.public_key_type, SCHEME);
    assert!(ml_dsa.is_public_key_used);

    // Dropping the threshold byte leaves invalid MultiKey BCS.
    event.public_key.pop();
    assert!(PublicKeyAuthKeyHelper::create_helper_from_key_rotation_event(&event, 1).is_none());
}

// The `multi_key` transaction as the transaction stream delivers it, with the
// sender's Account resource write.
pub(super) fn multi_key_transaction(version: u64) -> Transaction {
    let signature = Signature {
        r#type: signature::Type::SingleSender as i32,
        signature: Some(signature::Signature::SingleSender(SingleSender {
            sender: Some(multi_key_signature()),
        })),
    };
    Transaction {
        version,
        timestamp: Some(Timestamp::default()),
        info: Some(TransactionInfo {
            success: true,
            changes: vec![account_write()],
            ..Default::default()
        }),
        txn_data: Some(TxnData::User(UserTransaction {
            request: Some(UserTransactionRequest {
                sender: MULTI_KEY_ADDRESS.to_string(),
                expiration_timestamp_secs: Some(Timestamp::default()),
                signature: Some(signature),
                ..Default::default()
            }),
            ..Default::default()
        })),
        ..Default::default()
    }
}

fn multi_key_signature() -> AccountSignature {
    let ed25519 = any_signature::SignatureVariant::Ed25519(Ed25519 {
        signature: vector_bytes("/multi_key/ed25519_signature_hex"),
    });
    let ml_dsa = any_signature::SignatureVariant::MlDsa44(MlDsa44 {
        signature: vector_bytes("/multi_key/ml_dsa_signature_hex"),
    });
    AccountSignature {
        r#type: account_signature::Type::MultiKey as i32,
        signature: Some(account_signature::Signature::MultiKeySignature(
            MultiKeySignature {
                public_keys: vec![
                    public_key(
                        any_public_key::Type::Ed25519,
                        "/keys/ed25519_public_key_hex",
                    ),
                    public_key(any_public_key::Type::MlDsa44, "/keys/ml_dsa_public_key_hex"),
                ],
                signatures: vec![
                    indexed_signature(0, any_signature::Type::Ed25519, ed25519),
                    indexed_signature(1, any_signature::Type::MlDsa44, ml_dsa),
                ],
                signatures_required: 2,
            },
        )),
    }
}

fn account_write() -> WriteSetChange {
    WriteSetChange {
        r#type: write_set_change::Type::WriteResource as i32,
        change: Some(write_set_change::Change::WriteResource(WriteResource {
            address: MULTI_KEY_ADDRESS.to_string(),
            r#type: Some(MoveStructTag {
                address: "0x1".to_string(),
                module: "account".to_string(),
                name: "Account".to_string(),
                generic_type_params: vec![],
            }),
            data: json!({ "authentication_key": MULTI_KEY_ADDRESS }).to_string(),
            ..Default::default()
        })),
    }
}

fn public_key(key_type: any_public_key::Type, pointer: &str) -> AnyPublicKey {
    AnyPublicKey {
        r#type: key_type as i32,
        public_key: vector_bytes(pointer),
    }
}

fn indexed_signature(
    index: u32,
    signature_type: any_signature::Type,
    variant: any_signature::SignatureVariant,
) -> IndexedSignature {
    IndexedSignature {
        index,
        signature: Some(AnySignature {
            r#type: signature_type as i32,
            signature_variant: Some(variant),
            ..Default::default()
        }),
    }
}

fn hex_vector(pointer: &str) -> String {
    format!("0x{}", vector(pointer))
}

fn vector_bytes(pointer: &str) -> Vec<u8> {
    hex::decode(vector(pointer)).unwrap()
}

fn vector(pointer: &str) -> String {
    let vectors: Value = serde_json::from_str(VECTORS).unwrap();
    vectors
        .pointer(pointer)
        .and_then(Value::as_str)
        .unwrap()
        .to_string()
}
