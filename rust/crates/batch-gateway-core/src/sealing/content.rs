//! Content layer primitives: HKDF-SHA-256 key derivation and AES-256-GCM.

use openssl::error::ErrorStack;
use openssl::md::Md;
use openssl::pkey::Id;
use openssl::pkey_ctx::PkeyCtx;
use openssl::symm::{Cipher, decrypt_aead, encrypt_aead};

use crate::sealing::keys::SecretBuf;

/// Length in bytes of an AES-256 key.
pub(crate) const KEY_LEN: usize = 32;

/// Length in bytes of an AES-GCM nonce.
pub(crate) const NONCE_LEN: usize = 12;

/// Length in bytes of an AES-GCM authentication tag.
pub(crate) const TAG_LEN: usize = 16;

/// HKDF-SHA-256 (RFC 5869) extract-and-expand to an AES-256 key.
pub(crate) fn hkdf_sha256(
    ikm: &[u8],
    salt: Option<&[u8]>,
    info: &[u8],
) -> Result<SecretBuf, ErrorStack> {
    let mut ctx = PkeyCtx::new_id(Id::HKDF)?;
    ctx.derive_init()?;
    ctx.set_hkdf_md(Md::sha256())?;
    ctx.set_hkdf_key(ikm)?;
    if let Some(salt) = salt {
        ctx.set_hkdf_salt(salt)?;
    }
    ctx.add_hkdf_info(info)?;
    let mut key = SecretBuf::zeroed(KEY_LEN);
    ctx.derive(Some(key.as_mut_slice()))?;
    Ok(key)
}

/// AES-256-GCM encryption returning the ciphertext and the tag.
pub(crate) fn aes_256_gcm_seal(
    key: &[u8],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<(Vec<u8>, [u8; TAG_LEN]), ErrorStack> {
    let mut tag = [0u8; TAG_LEN];
    let ciphertext = encrypt_aead(
        Cipher::aes_256_gcm(),
        key,
        Some(nonce),
        aad,
        plaintext,
        &mut tag,
    )?;
    Ok((ciphertext, tag))
}

/// AES-256-GCM decryption; fails when the tag does not authenticate the inputs.
pub(crate) fn aes_256_gcm_open(
    key: &[u8],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    ciphertext: &[u8],
    tag: &[u8],
) -> Result<Vec<u8>, ErrorStack> {
    decrypt_aead(
        Cipher::aes_256_gcm(),
        key,
        Some(nonce),
        aad,
        ciphertext,
        tag,
    )
}

#[cfg(test)]
mod tests {
    use crate::sealing::content::{aes_256_gcm_open, aes_256_gcm_seal, hkdf_sha256};

    fn hex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    struct GcmVector {
        name: &'static str,
        key: &'static str,
        nonce: &'static str,
        aad: &'static str,
        plaintext: &'static str,
        ciphertext: &'static str,
        tag: &'static str,
    }

    #[test]
    fn aes_256_gcm_matches_published_vectors() {
        let vectors = [
            GcmVector {
                name: "McGrew-Viega GCM test case 14 (AES-256, zero key, one block)",
                key: "0000000000000000000000000000000000000000000000000000000000000000",
                nonce: "000000000000000000000000",
                aad: "",
                plaintext: "00000000000000000000000000000000",
                ciphertext: "cea7403d4d606b6e074ec5d3baf39d18",
                tag: "d0d1c8a799996bf0265b98b5d48ab919",
            },
            GcmVector {
                name: "McGrew-Viega GCM test case 16 (AES-256, with AAD)",
                key: "feffe9928665731c6d6a8f9467308308feffe9928665731c6d6a8f9467308308",
                nonce: "cafebabefacedbaddecaf888",
                aad: "feedfacedeadbeeffeedfacedeadbeefabaddad2",
                plaintext: "d9313225f88406e5a55909c5aff5269a86a7a9531534f7da2e4c303d8a318a721c3c0c95956809532fcf0e2449a6b525b16aedf5aa0de657ba637b39",
                ciphertext: "522dc1f099567d07f47f37a32a84427d643a8cdcbfe5c0c97598a2bd2555d1aa8cb08e48590dbb3da7b08b1056828838c5f61e6393ba7a0abcc9f662",
                tag: "76fc6ece0f4e1768cddf8853bb2d551b",
            },
        ];
        for vector in vectors {
            let key = hex(vector.key);
            let nonce: [u8; 12] = hex(vector.nonce).try_into().unwrap();
            let aad = hex(vector.aad);
            let plaintext = hex(vector.plaintext);
            let (ciphertext, tag) = aes_256_gcm_seal(&key, &nonce, &aad, &plaintext).unwrap();
            assert_eq!(ciphertext, hex(vector.ciphertext), "{}", vector.name);
            assert_eq!(tag.to_vec(), hex(vector.tag), "{}", vector.name);
            let opened = aes_256_gcm_open(&key, &nonce, &aad, &ciphertext, &tag).unwrap();
            assert_eq!(opened, plaintext, "{}", vector.name);
        }
    }

    #[test]
    fn aes_256_gcm_open_rejects_any_changed_input() {
        let key = [7u8; 32];
        let nonce = [9u8; 12];
        let (ciphertext, tag) = aes_256_gcm_seal(&key, &nonce, b"aad", b"secret").unwrap();
        let mut bad_tag = tag;
        bad_tag[0] ^= 1;
        let mut bad_ciphertext = ciphertext.clone();
        bad_ciphertext[0] ^= 1;
        let mut bad_nonce = nonce;
        bad_nonce[11] ^= 1;
        let mut bad_key = key;
        bad_key[31] ^= 1;
        type Case<'a> = (&'a str, [u8; 32], [u8; 12], &'a [u8], &'a [u8], &'a [u8]);
        let cases: [Case<'_>; 5] = [
            ("tag", key, nonce, b"aad", &ciphertext, &bad_tag),
            ("ciphertext", key, nonce, b"aad", &bad_ciphertext, &tag),
            ("nonce", key, bad_nonce, b"aad", &ciphertext, &tag),
            ("key", bad_key, nonce, b"aad", &ciphertext, &tag),
            ("aad", key, nonce, b"aae", &ciphertext, &tag),
        ];
        for (name, key, nonce, aad, ciphertext, tag) in cases {
            assert!(
                aes_256_gcm_open(&key, &nonce, aad, ciphertext, tag).is_err(),
                "{name}"
            );
        }
    }

    #[test]
    fn hkdf_sha256_matches_rfc_5869_test_case_1() {
        let ikm = hex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b");
        let salt = hex("000102030405060708090a0b0c");
        let info = hex("f0f1f2f3f4f5f6f7f8f9");
        let okm = hkdf_sha256(&ikm, Some(&salt), &info).unwrap();
        assert_eq!(
            okm.as_slice(),
            hex("3cb25f25faacd57a90434f64d0362f2a2d2d0a90cf1a5a4c5db02d56ecc4c5bf").as_slice()
        );
    }

    #[test]
    fn hkdf_sha256_matches_rfc_5869_test_case_3_without_salt() {
        let ikm = hex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b");
        let okm = hkdf_sha256(&ikm, None, b"").unwrap();
        assert_eq!(
            okm.as_slice(),
            hex("8da4e775a563c18f715f802a063c5a31b8a11f5c5ee1879ec3454e5f3c738d2d").as_slice()
        );
    }
}
