// Copyright (c) Aptos Foundation
// Licensed pursuant to the Innovation-Enabling Source Code License, available at https://github.com/aptos-labs/aptos-core/blob/main/LICENSE

use super::*;

#[test]
fn signature_and_rotation_event_agree_on_each_key_type() {
    for key in one_key_of_each_type() {
        let signed = from_signature(vec![key.clone()], 1, &[0]).unwrap();
        let rotated =
            from_rotation_event(account_public_key_bytes(&signed), [0x80, 0, 0, 0]).unwrap();
        assert_eq!(rotated.account_public_key, signed.account_public_key);
        assert_eq!(indexed_keys(&rotated), indexed_keys(&signed));
        // The key's bytes as the transaction stream carries them.
        assert_eq!(
            signed.keys[0].public_key,
            format!("0x{}", hex::encode(&key.public_key))
        );
    }
}

#[test]
fn signature_and_rotation_event_agree_on_a_multi_key_of_every_type() {
    let signed = from_signature(one_key_of_each_type(), 3, &[0, 2, 6]).unwrap();
    // Keys 0, 2 and 6 verified, as the signers above.
    let rotated =
        from_rotation_event(account_public_key_bytes(&signed), [0b1010_0010, 0, 0, 0]).unwrap();
    assert_eq!(rotated.account_public_key, signed.account_public_key);
    assert_eq!(indexed_keys(&rotated), indexed_keys(&signed));

    let key_types: Vec<_> = signed
        .keys
        .iter()
        .map(|key| key.public_key_type.as_str())
        .collect();
    assert_eq!(key_types, [
        "ed25519",
        "secp256k1_ecdsa",
        "secp256r1_ecdsa",
        "keyless",
        "federated_keyless",
        "slh_dsa_sha2_128s",
        "ml_dsa_44",
    ]);
}

/// Wallets deserialize `account_public_key` to recover the account, so it
/// must stay the MultiKey's BCS. Each key is its `AnyPublicKey` variant, then
/// a fixed-size key's BCS length and bytes, or a keyless key's struct BCS.
/// The ML-DSA-44 encoding is checked against aptos-core's vectors in
/// `ml_dsa_44_tests`.
#[test]
fn account_public_key_is_the_multi_key_bcs() {
    let keys = one_key_of_each_type()[..6].to_vec();
    let signed = from_signature(keys, 2, &[1, 4]).unwrap();
    let expected = [
        "0x06",
        "0020",
        ED25519,
        "0141",
        SECP256K1_ECDSA,
        "0241",
        SECP256R1_ECDSA,
        "03",
        KEYLESS,
        "04",
        FEDERATED_KEYLESS_JWK_ADDR,
        KEYLESS,
        "0520",
        SLH_DSA_SHA2_128S,
        "02",
    ]
    .concat();
    assert_eq!(signed.account_public_key, expected);
}
