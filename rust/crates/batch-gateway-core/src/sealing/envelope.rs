//! Envelope byte format: header, scheme fields, nonce, ciphertext and tag.

use crate::sealing::content::{NONCE_LEN, TAG_LEN, aes_256_gcm_open, aes_256_gcm_seal};
use crate::sealing::kem::P384_ENC_LEN;
use crate::sealing::keys::SecretBuf;
use crate::sealing::{KeyId, MalformedEnvelope, SealError, SealedBytes};

/// The envelope format version written by this module.
pub(crate) const FORMAT_VERSION: u8 = 1;

/// Length in bytes of the per-envelope HKDF salt of the symmetric scheme.
pub(crate) const SALT_LEN: usize = 32;

/// Key protection scheme recorded in the envelope header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SchemeId {
    /// No key protection; the body is the plaintext.
    Plaintext,
    /// Content key derived from a keyring key and a per-envelope salt.
    Symmetric,
    /// Content key derived from an ephemeral-static ECDH P-384 key agreement.
    KemEcdhP384,
}

impl SchemeId {
    /// The header byte of this scheme.
    pub(crate) fn to_byte(self) -> u8 {
        match self {
            Self::Plaintext => 0,
            Self::Symmetric => 1,
            Self::KemEcdhP384 => 2,
        }
    }

    fn from_byte(byte: u8) -> Result<Self, SealError> {
        match byte {
            0 => Ok(Self::Plaintext),
            1 => Ok(Self::Symmetric),
            2 => Ok(Self::KemEcdhP384),
            other => Err(SealError::UnsupportedScheme(other)),
        }
    }

    fn fields_len(self) -> usize {
        match self {
            Self::Plaintext => 0,
            Self::Symmetric => SALT_LEN,
            Self::KemEcdhP384 => P384_ENC_LEN,
        }
    }
}

/// Content cipher recorded in the envelope header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CipherId {
    None,
    Aes256Gcm,
}

impl CipherId {
    fn to_byte(self) -> u8 {
        match self {
            Self::None => 0,
            Self::Aes256Gcm => 1,
        }
    }

    fn from_byte(byte: u8) -> Result<Self, SealError> {
        match byte {
            0 => Ok(Self::None),
            1 => Ok(Self::Aes256Gcm),
            other => Err(SealError::UnsupportedCipher(other)),
        }
    }
}

/// A parsed envelope borrowing from the stored bytes.
#[derive(Debug)]
pub(crate) enum Envelope<'a> {
    /// A plaintext envelope and its body.
    Plaintext(&'a [u8]),
    /// An encrypted envelope.
    Sealed(SealedEnvelope<'a>),
}

/// The regions of an encrypted envelope.
#[derive(Debug)]
pub(crate) struct SealedEnvelope<'a> {
    /// Key protection scheme.
    pub(crate) scheme: SchemeId,
    /// Key id bytes as stored.
    pub(crate) key_id: &'a [u8],
    /// Scheme-specific fields: the salt or the encapsulation.
    pub(crate) fields: &'a [u8],
    authenticated: &'a [u8],
    nonce: &'a [u8; NONCE_LEN],
    ciphertext: &'a [u8],
    tag: &'a [u8],
}

impl SealedEnvelope<'_> {
    /// Decrypt and authenticate the body under `content_key` and the caller's `aad`.
    pub(crate) fn open(&self, content_key: &SecretBuf, aad: &[u8]) -> Result<Vec<u8>, SealError> {
        aes_256_gcm_open(
            content_key.as_slice(),
            self.nonce,
            &[self.authenticated, aad].concat(),
            self.ciphertext,
            self.tag,
        )
        .map_err(|_| SealError::AuthenticationFailed)
    }
}

/// Parse stored envelope bytes.
pub(crate) fn parse(bytes: &[u8]) -> Result<Envelope<'_>, SealError> {
    let truncated = || SealError::Malformed(MalformedEnvelope::Truncated);
    let (&version, rest) = bytes.split_first().ok_or_else(truncated)?;
    if version != FORMAT_VERSION {
        return Err(SealError::UnsupportedVersion(version));
    }
    let (&scheme, rest) = rest.split_first().ok_or_else(truncated)?;
    let scheme = SchemeId::from_byte(scheme)?;
    let (&cipher, rest) = rest.split_first().ok_or_else(truncated)?;
    let cipher = CipherId::from_byte(cipher)?;
    let (&key_id_len, rest) = rest.split_first().ok_or_else(truncated)?;
    let (key_id, rest) = rest
        .split_at_checked(usize::from(key_id_len))
        .ok_or_else(truncated)?;
    match (scheme, cipher) {
        (SchemeId::Plaintext, CipherId::None) if key_id.is_empty() => Ok(Envelope::Plaintext(rest)),
        (SchemeId::Plaintext, CipherId::None) => {
            Err(SealError::Malformed(MalformedEnvelope::KeyIdOnPlaintext))
        }
        (SchemeId::Plaintext, CipherId::Aes256Gcm) | (_, CipherId::None) => {
            Err(SealError::Malformed(MalformedEnvelope::CipherMismatch))
        }
        (_, CipherId::Aes256Gcm) if key_id.is_empty() => {
            Err(SealError::Malformed(MalformedEnvelope::EmptyKeyId))
        }
        (scheme, CipherId::Aes256Gcm) => {
            let (fields, rest) = rest
                .split_at_checked(scheme.fields_len())
                .ok_or_else(truncated)?;
            let (nonce, rest) = rest.split_at_checked(NONCE_LEN).ok_or_else(truncated)?;
            let nonce = <&[u8; NONCE_LEN]>::try_from(nonce).map_err(|_| truncated())?;
            let ciphertext_len = rest.len().checked_sub(TAG_LEN).ok_or_else(truncated)?;
            let (ciphertext, tag) = rest
                .split_at_checked(ciphertext_len)
                .ok_or_else(truncated)?;
            let authenticated_len = bytes.len().saturating_sub(rest.len());
            let authenticated = bytes.get(..authenticated_len).ok_or_else(truncated)?;
            Ok(Envelope::Sealed(SealedEnvelope {
                scheme,
                key_id,
                fields,
                authenticated,
                nonce,
                ciphertext,
                tag,
            }))
        }
    }
}

/// A plaintext envelope around `plaintext`.
pub(crate) fn plaintext(plaintext: &[u8]) -> SealedBytes {
    let mut out = vec![
        FORMAT_VERSION,
        SchemeId::Plaintext.to_byte(),
        CipherId::None.to_byte(),
        0,
    ];
    out.extend_from_slice(plaintext);
    SealedBytes::from_stored(out)
}

/// An AES-256-GCM envelope whose header, scheme fields and nonce are authenticated together
/// with the caller's `aad`.
pub(crate) fn seal(
    scheme: SchemeId,
    key_id: &KeyId,
    fields: &[u8],
    content_key: &SecretBuf,
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<SealedBytes, SealError> {
    let mut out = vec![
        FORMAT_VERSION,
        scheme.to_byte(),
        CipherId::Aes256Gcm.to_byte(),
        key_id.encoded_len(),
    ];
    out.extend_from_slice(key_id.as_str().as_bytes());
    out.extend_from_slice(fields);
    out.extend_from_slice(nonce);
    let (ciphertext, tag) = aes_256_gcm_seal(
        content_key.as_slice(),
        nonce,
        &[out.as_slice(), aad].concat(),
        plaintext,
    )
    .map_err(SealError::Backend)?;
    out.extend_from_slice(&ciphertext);
    out.extend_from_slice(&tag);
    Ok(SealedBytes::from_stored(out))
}

#[cfg(test)]
mod tests {
    use crate::sealing::envelope::{Envelope, SALT_LEN, SchemeId, parse, plaintext, seal};
    use crate::sealing::keys::SecretBuf;
    use crate::sealing::{KeyId, MalformedEnvelope, SealError};

    fn sealed_bytes() -> Vec<u8> {
        seal(
            SchemeId::Symmetric,
            &KeyId::try_from("k1".to_owned()).unwrap(),
            &[5; SALT_LEN],
            &SecretBuf::new(vec![1; 32]),
            &[2; 12],
            b"aad",
            b"body",
        )
        .unwrap()
        .as_bytes()
        .to_vec()
    }

    #[test]
    fn parse_reads_every_region_of_a_sealed_envelope() {
        let bytes = sealed_bytes();
        assert_eq!(bytes.len(), 4 + 2 + SALT_LEN + 12 + 4 + 16);
        assert_eq!(&bytes[..6], &[1, 1, 1, 2, b'k', b'1']);
        let Envelope::Sealed(envelope) = parse(&bytes).unwrap() else {
            panic!("expected a sealed envelope");
        };
        assert_eq!(envelope.scheme, SchemeId::Symmetric);
        assert_eq!(envelope.key_id, b"k1");
        assert_eq!(envelope.fields, &[5; SALT_LEN]);
        assert_eq!(envelope.nonce, &[2; 12]);
        assert_eq!(envelope.ciphertext.len(), 4);
        assert_eq!(envelope.tag.len(), 16);
        assert_eq!(envelope.authenticated, &bytes[..6 + SALT_LEN + 12]);
        assert_eq!(
            envelope.open(&SecretBuf::new(vec![1; 32]), b"aad").unwrap(),
            b"body"
        );
    }

    #[test]
    fn parse_reads_a_plaintext_envelope() {
        let stored = plaintext(b"body");
        assert_eq!(stored.as_bytes(), &[1, 0, 0, 0, b'b', b'o', b'd', b'y']);
        assert!(matches!(
            parse(stored.as_bytes()).unwrap(),
            Envelope::Plaintext(b"body")
        ));
        assert!(matches!(
            parse(&[1, 0, 0, 0]).unwrap(),
            Envelope::Plaintext(b"")
        ));
    }

    #[test]
    fn parse_rejects_bad_headers_with_typed_errors() {
        let cases: [(&str, Vec<u8>, SealError); 12] = [
            (
                "empty",
                vec![],
                SealError::Malformed(MalformedEnvelope::Truncated),
            ),
            (
                "version only",
                vec![1],
                SealError::Malformed(MalformedEnvelope::Truncated),
            ),
            (
                "no cipher",
                vec![1, 1],
                SealError::Malformed(MalformedEnvelope::Truncated),
            ),
            (
                "no key id length",
                vec![1, 1, 1],
                SealError::Malformed(MalformedEnvelope::Truncated),
            ),
            (
                "version 0",
                vec![0, 1, 1, 0],
                SealError::UnsupportedVersion(0),
            ),
            (
                "version 2",
                vec![2, 1, 1, 0],
                SealError::UnsupportedVersion(2),
            ),
            (
                "unknown scheme",
                vec![1, 9, 1, 0],
                SealError::UnsupportedScheme(9),
            ),
            (
                "unknown cipher",
                vec![1, 1, 7, 0],
                SealError::UnsupportedCipher(7),
            ),
            (
                "key id past end",
                vec![1, 1, 1, 5, b'k'],
                SealError::Malformed(MalformedEnvelope::Truncated),
            ),
            (
                "plaintext with key id",
                vec![1, 0, 0, 1, b'k'],
                SealError::Malformed(MalformedEnvelope::KeyIdOnPlaintext),
            ),
            (
                "plaintext with cipher",
                vec![1, 0, 1, 0],
                SealError::Malformed(MalformedEnvelope::CipherMismatch),
            ),
            (
                "sealed without cipher",
                vec![1, 1, 0, 1, b'k'],
                SealError::Malformed(MalformedEnvelope::CipherMismatch),
            ),
        ];
        for (name, bytes, expected) in cases {
            let err = parse(&bytes).expect_err(name);
            assert_eq!(format!("{err:?}"), format!("{expected:?}"), "{name}");
        }
        let mut no_key_id = sealed_bytes();
        no_key_id[3] = 0;
        no_key_id.drain(4..6);
        assert!(matches!(
            parse(&no_key_id),
            Err(SealError::Malformed(MalformedEnvelope::EmptyKeyId))
        ));
    }

    #[test]
    fn parse_rejects_every_truncation_shorter_than_the_minimum() {
        let bytes = sealed_bytes();
        let minimum = 4 + 2 + SALT_LEN + 12 + 16;
        for len in 0..minimum {
            assert!(
                matches!(
                    parse(&bytes[..len]),
                    Err(SealError::Malformed(MalformedEnvelope::Truncated))
                ),
                "len {len}"
            );
        }
        assert!(parse(&bytes[..minimum]).is_ok());
    }
}
