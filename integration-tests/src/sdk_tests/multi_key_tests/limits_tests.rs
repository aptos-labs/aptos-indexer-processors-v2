// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use super::*;

#[test]
fn thirty_two_keys_are_indexed_on_both_paths() {
    let signed = from_signature(ml_dsa_44_keys(32), 2, &[0, 31]).unwrap();
    let multi_key_bcs = account_public_key_bytes(&signed);
    assert_eq!(multi_key_bcs, ml_dsa_44_multi_key_bcs(32, 2));
    // Longer than the 13000 characters `account_public_key` used to hold.
    assert_eq!(signed.account_public_key.len(), 2 + 2 * multi_key_bcs.len());
    assert!(signed.account_public_key.len() > 13000);
    assert_eq!(signed.keys.len(), 32);

    // Keys 0 and 31 verified, as the signers above.
    let rotated = from_rotation_event(multi_key_bcs, [0x80, 0, 0, 0x01]).unwrap();
    assert_eq!(rotated.account_public_key, signed.account_public_key);
    assert_eq!(indexed_keys(&rotated), indexed_keys(&signed));
}

#[test]
fn more_than_thirty_two_keys_are_skipped() {
    let skips = SkipCounter::new("key_count");
    assert!(from_signature(ml_dsa_44_keys(33), 1, &[0]).is_none());
    assert!(from_rotation_event(ml_dsa_44_multi_key_bcs(33, 1), [0x80, 0, 0, 0]).is_none());
    assert!(from_signature(vec![], 0, &[]).is_none());
    assert!(from_rotation_event(ml_dsa_44_multi_key_bcs(0, 0), [0; 4]).is_none());
    skips.assert_counted(2, 2);
}

#[test]
fn signatures_required_must_be_between_one_and_key_count() {
    let skips = SkipCounter::new("signatures_required");
    for signatures_required in [0, 3] {
        assert!(from_signature(ml_dsa_44_keys(2), signatures_required, &[0]).is_none());
        let multi_key_bcs = ml_dsa_44_multi_key_bcs(2, signatures_required as u8);
        assert!(from_rotation_event(multi_key_bcs, [0x80, 0, 0, 0]).is_none());
    }
    // Does not fit the MultiKey's u8.
    assert!(from_signature(ml_dsa_44_keys(2), 257, &[0]).is_none());
    skips.assert_counted(3, 2);
}

#[test]
fn keys_must_have_their_type_length() {
    let skips = SkipCounter::new("invalid_key");
    let short_ed25519 = any_public_key(Type::Ed25519, vec![1; 31]);
    assert!(from_signature(vec![short_ed25519], 1, &[0]).is_none());
    let mut long_ml_dsa_44 = ml_dsa_44_key();
    long_ml_dsa_44.public_key.push(0);
    assert!(from_signature(vec![long_ml_dsa_44], 1, &[0]).is_none());
    // A keyless key with a byte after its BCS.
    let mut keyless = one_key_of_each_type().swap_remove(3);
    keyless.public_key.push(0);
    assert!(from_signature(vec![keyless], 1, &[0]).is_none());

    // One Ed25519 key of 31 bytes: count, variant, length, bytes, threshold.
    let mut multi_key_bcs = vec![1, 0, 31];
    multi_key_bcs.extend([1; 31]);
    multi_key_bcs.push(1);
    assert!(from_rotation_event(multi_key_bcs, [0x80, 0, 0, 0]).is_none());
    skips.assert_counted(3, 1);
}

#[test]
fn unknown_key_types_are_skipped() {
    let skips = SkipCounter::new("unknown_key_type");
    // A type from a newer proto than this build knows, and an unset type.
    for key_type in [Type::MlDsa44 as i32 + 1, Type::Unspecified as i32] {
        let mut key = ml_dsa_44_key();
        key.r#type = key_type;
        assert!(from_signature(vec![ml_dsa_44_key(), key], 1, &[0]).is_none());
    }
    skips.assert_counted(2, 0);

    let skips = SkipCounter::new("invalid_bcs");
    // `AnyPublicKey` variant 7 does not exist yet.
    let mut multi_key_bcs = ml_dsa_44_multi_key_bcs(1, 1);
    multi_key_bcs[1] = 7;
    assert!(from_rotation_event(multi_key_bcs, [0x80, 0, 0, 0]).is_none());
    skips.assert_counted(0, 1);
}
