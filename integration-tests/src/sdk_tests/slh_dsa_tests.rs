// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use aptos_indexer_processor_sdk::aptos_protos::transaction::v1::Transaction;
use processor::processors::{
    account_restoration::{
        account_restoration_models::{
            account_restoration_utils::KeyRotationToPublicKeyEvent,
            public_key_auth_keys::PublicKeyAuthKeyHelper,
        },
        account_restoration_processor_helpers::parse_account_restoration_models,
    },
    user_transaction::user_transaction_parse,
};
use serde_json::json;

// Captured from a feature-enabled Aptos localnet RawData stream.
const ROTATION: &[u8] = include_bytes!("test_transactions/slh_dsa/rotation.json");
const MULTI: &[u8] = include_bytes!("test_transactions/slh_dsa/multi.json");
const SCHEME: &str = "slh_dsa_sha2_128s";
const AUTH_KEY: &str = "0x0007e358f1086f1465a9525482154ffa79bbfee31bd689208ddde3c482019e80";
const PQ_KEY: &str = "0x222222222222222222222222222222220fd2c19fce993fa6d5c9884433ad85fa";
// Canonical MultiKey BCS from the TS SDK.
const MULTI_KEY_BCS: &str = concat!(
    "0x020020d04ab232742bb4ab3a1368bd4615e4e6d0224ab71a016baf8520a332c9778737",
    "0520222222222222222222222222222222220fd2c19fce993fa6d5c9884433ad85fa01",
);

#[test]
fn multikey_attributes_signature_to_indexed_key() {
    let (_, signatures) = user_transaction_parse(vec![transaction(MULTI)]);
    let [signature] = signatures.as_slice() else {
        panic!("expected one signature")
    };
    assert_eq!(signature.multi_sig_index, 0);
    assert_eq!(signature.public_key_indices, json!([1]));
    assert_eq!(signature.public_key, PQ_KEY);
    assert_eq!(signature.public_key_type.as_deref(), Some(SCHEME));
    assert_eq!(signature.any_signature_type.as_deref(), Some(SCHEME));
    assert_eq!(signature.signature.len(), 2 + 2 * 7856);
}

#[test]
fn auth_key_only_rotation_does_not_credit_old_signer() {
    let (rotated, keys) = parse_account_restoration_models(&vec![transaction(ROTATION)]);
    assert!(keys.is_empty());
    let [rotated] = rotated.as_slice() else {
        panic!("expected one auth key mapping")
    };
    assert_eq!(rotated.auth_key, AUTH_KEY);
    assert!(!rotated.is_auth_key_used);

    let (proved, keys) = parse_account_restoration_models(&vec![transaction(MULTI)]);
    let [proved] = proved.as_slice() else {
        panic!("expected one auth key mapping")
    };
    assert_eq!(proved.account_address, rotated.account_address);
    assert_eq!(proved.auth_key, AUTH_KEY);
    assert!(proved.is_auth_key_used);
    assert_eq!(keys.len(), 2);
    assert!(keys.iter().any(|key| key.public_key == PQ_KEY));
    for key in keys {
        assert_eq!(key.account_public_key, MULTI_KEY_BCS);
        assert_eq!(key.is_public_key_used, key.public_key == PQ_KEY);
    }
}

#[test]
fn rotation_event_decodes_slh_dsa_multikey() {
    // One SLH-DSA key: count, variant, length, bytes, then threshold.
    let mut public_key = vec![1, 5, 32];
    public_key.extend([0x22; 32]);
    public_key.push(1);
    let mut event = KeyRotationToPublicKeyEvent {
        public_key,
        public_key_scheme: 3,
        verified_public_key_bit_map: vec![0x80, 0, 0, 0],
        old_auth_key: vec![],
        new_auth_key: vec![],
    };
    let helper = PublicKeyAuthKeyHelper::create_helper_from_key_rotation_event(&event, 1).unwrap();
    let [key] = helper.keys.as_slice() else {
        panic!("expected one key")
    };
    assert_eq!(key.public_key_type, SCHEME);
    assert_eq!(key.public_key, format!("0x{}", "22".repeat(32)));
    assert!(key.is_public_key_used);

    event.public_key.pop();
    assert!(PublicKeyAuthKeyHelper::create_helper_from_key_rotation_event(&event, 1).is_none());
}

fn transaction(fixture: &[u8]) -> Transaction {
    serde_json::from_slice(fixture).unwrap()
}
