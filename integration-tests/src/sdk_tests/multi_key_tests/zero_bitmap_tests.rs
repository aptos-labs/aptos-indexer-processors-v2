// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use super::*;
use processor::processors::account_restoration::account_restoration_processor_helpers::parse_account_restoration_models;

const ROTATE_FROM_PUBLIC_KEY: &str = "0x1::account::rotate_authentication_key_from_public_key";

/// `account.move`'s `rotate_authentication_key_from_public_key` to a
/// MultiKey. No new key signs, so the event's bitmap is `[0, 0, 0, 0]`.
fn rotation_transaction(multi_key_bcs: &[u8]) -> Transaction {
    let event = key_rotation_event("0x00000000", 3, multi_key_bcs);
    let signature = ed25519_signature();
    user_transaction(
        1,
        signature,
        ROTATE_FROM_PUBLIC_KEY,
        vec![event],
        NEW_AUTH_KEY,
    )
}

fn multi_key_bcs() -> Vec<u8> {
    account_public_key_bytes(&from_signature(one_key_of_each_type(), 1, &[0]).unwrap())
}

#[test]
fn unverified_rotation_indexes_every_key_as_unused() {
    let multi_key_bcs = multi_key_bcs();
    let txn = rotation_transaction(&multi_key_bcs);
    let (auth_keys, rows) = parse_account_restoration_models(&vec![txn]);

    let [auth_key] = auth_keys.as_slice() else {
        panic!("expected one auth key mapping")
    };
    assert_eq!(auth_key.account_address, ACCOUNT);
    assert_eq!(auth_key.auth_key, NEW_AUTH_KEY);
    assert!(!auth_key.is_auth_key_used);

    assert_eq!(rows.len(), 7);
    for row in rows {
        assert_eq!(row.auth_key, NEW_AUTH_KEY);
        assert_eq!(
            row.account_public_key,
            format!("0x{}", hex::encode(&multi_key_bcs))
        );
        assert_eq!(row.signature_type, "multi_key_signature");
        assert!(!row.is_public_key_used);
    }
}

#[test]
fn later_signature_marks_only_its_signer_used() {
    let signed = user_transaction(
        2,
        multi_key_signature(one_key_of_each_type(), 1, &[2]),
        "0x1::aptos_account::transfer",
        vec![],
        NEW_AUTH_KEY,
    );
    let txns = vec![rotation_transaction(&multi_key_bcs()), signed];
    let (auth_keys, rows) = parse_account_restoration_models(&txns);

    let [auth_key] = auth_keys.as_slice() else {
        panic!("expected one auth key mapping")
    };
    assert_eq!(auth_key.last_transaction_version, 2);
    assert!(auth_key.is_auth_key_used);

    assert_eq!(rows.len(), 7);
    let used: Vec<_> = rows
        .iter()
        .filter(|row| row.is_public_key_used)
        .map(|row| row.public_key_type.as_str())
        .collect();
    assert_eq!(used, ["secp256r1_ecdsa"]);
}
