//! The envelope sealer built from settings.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::sealing::content::{NONCE_LEN, hkdf_sha256};
use crate::sealing::envelope::{self, Envelope, SALT_LEN, SchemeId, SealedEnvelope};
use crate::sealing::kem::{self, KemOpener, KemRecipient};
use crate::sealing::keys::{EnvLookup, SecretBuf, SymmetricKey, load_symmetric_key, one_source};
use crate::sealing::{
    KeyId, SealError, SealedBytes, Sealer, SealingConfigError, SealingScheme, SealingSettings,
};

const SYMMETRIC_INFO: &[u8] = b"batch-gateway sealing v1 symmetric";

/// What new envelopes are sealed with.
#[derive(Clone, Debug)]
enum SealTarget {
    Plaintext,
    Symmetric {
        key_id: KeyId,
        key: Arc<SymmetricKey>,
    },
    Kem {
        key_id: KeyId,
        recipient: Arc<KemRecipient>,
    },
}

/// A [`Sealer`] that writes one configured scheme and opens every configured key. Clones share
/// the loaded key material.
#[derive(Clone, Debug)]
pub struct EnvelopeSealer {
    target: SealTarget,
    symmetric: BTreeMap<KeyId, Arc<SymmetricKey>>,
    kem: BTreeMap<KeyId, Arc<KemOpener>>,
    accept_plaintext: bool,
}

impl Sealer for EnvelopeSealer {
    fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<SealedBytes, SealError> {
        match &self.target {
            SealTarget::Plaintext => Ok(envelope::plaintext(plaintext)),
            SealTarget::Symmetric { key_id, key } => {
                let mut salt = [0u8; SALT_LEN];
                let mut nonce = [0u8; NONCE_LEN];
                openssl::rand::rand_bytes(&mut salt).map_err(SealError::Backend)?;
                openssl::rand::rand_bytes(&mut nonce).map_err(SealError::Backend)?;
                seal_symmetric(key_id, key, &salt, &nonce, aad, plaintext)
            }
            SealTarget::Kem { key_id, recipient } => {
                let mut nonce = [0u8; NONCE_LEN];
                openssl::rand::rand_bytes(&mut nonce).map_err(SealError::Backend)?;
                let (content_key, enc) = recipient.encapsulate().map_err(SealError::Backend)?;
                envelope::seal(
                    recipient.scheme(),
                    key_id,
                    &enc,
                    &content_key,
                    &nonce,
                    aad,
                    plaintext,
                )
            }
        }
    }

    fn open(&self, aad: &[u8], sealed: &SealedBytes) -> Result<Vec<u8>, SealError> {
        match envelope::parse(sealed.as_bytes())? {
            Envelope::Plaintext(body) if self.accept_plaintext => Ok(body.to_vec()),
            Envelope::Plaintext(_) => Err(SealError::PlaintextNotPermitted),
            Envelope::Sealed(envelope) => {
                let content_key = self.content_key(&envelope)?;
                envelope.open(&content_key, aad)
            }
        }
    }
}

impl EnvelopeSealer {
    fn content_key(&self, envelope: &SealedEnvelope<'_>) -> Result<SecretBuf, SealError> {
        let unknown = || SealError::UnknownKeyId {
            key_id: String::from_utf8_lossy(envelope.key_id).into_owned(),
        };
        let key_id = std::str::from_utf8(envelope.key_id).map_err(|_| unknown())?;
        match envelope.scheme {
            SchemeId::Plaintext => Err(SealError::UnsupportedScheme(SchemeId::Plaintext.to_byte())),
            SchemeId::Symmetric => {
                let key = self.symmetric.get(key_id).ok_or_else(unknown)?;
                hkdf_sha256(key.as_slice(), Some(envelope.fields), SYMMETRIC_INFO)
                    .map_err(SealError::Backend)
            }
            scheme => {
                let opener = self
                    .kem
                    .get(key_id)
                    .filter(|opener| opener.scheme() == scheme)
                    .ok_or_else(unknown)?;
                opener.decapsulate(envelope.fields)
            }
        }
    }
}

/// Seal under a keyring key with a caller-chosen salt and nonce.
pub(crate) fn seal_symmetric(
    key_id: &KeyId,
    key: &SymmetricKey,
    salt: &[u8; SALT_LEN],
    nonce: &[u8; NONCE_LEN],
    aad: &[u8],
    plaintext: &[u8],
) -> Result<SealedBytes, SealError> {
    let content_key =
        hkdf_sha256(key.as_slice(), Some(salt), SYMMETRIC_INFO).map_err(SealError::Backend)?;
    envelope::seal(
        SchemeId::Symmetric,
        key_id,
        salt,
        &content_key,
        nonce,
        aad,
        plaintext,
    )
}

/// Build the sealer described by `settings`, reading environment variables through `env`.
pub(crate) fn build(
    settings: &SealingSettings,
    env: EnvLookup<'_>,
) -> Result<EnvelopeSealer, SealingConfigError> {
    let mut symmetric = BTreeMap::new();
    for key in &settings.symmetric.keys {
        let source =
            one_source(&key.id, key.file.as_deref(), key.env.as_deref())?.ok_or_else(|| {
                SealingConfigError::KeySourceMissing {
                    key_id: key.id.clone(),
                }
            })?;
        if symmetric.contains_key(&key.id) {
            return Err(SealingConfigError::DuplicateKeyId {
                scheme: SealingScheme::Symmetric,
                key_id: key.id.clone(),
            });
        }
        let loaded = Arc::new(load_symmetric_key(&key.id, source, env)?);
        symmetric.insert(key.id.clone(), loaded);
    }

    let kem_settings = settings.kem.as_ref();
    let mut kem_recipients = BTreeMap::new();
    let mut kem_openers = BTreeMap::new();
    for key in kem_settings
        .map(|kem| kem.keys.as_slice())
        .unwrap_or_default()
    {
        if kem_recipients.contains_key(&key.id) {
            return Err(SealingConfigError::DuplicateKeyId {
                scheme: SealingScheme::Kem,
                key_id: key.id.clone(),
            });
        }
        let loaded = kem::load(key, env)?;
        if let Some(opener) = loaded.opener {
            kem_openers.insert(key.id.clone(), Arc::new(opener));
        }
        kem_recipients.insert(key.id.clone(), loaded.recipient);
    }

    let symmetric_active = active_key(
        SealingScheme::Symmetric,
        settings.symmetric.active_key.as_ref(),
        &symmetric,
    )?;
    let kem_active = active_key(
        SealingScheme::Kem,
        kem_settings.and_then(|kem| kem.active_key.as_ref()),
        &kem_recipients,
    )?;

    let target = if settings.enabled {
        if settings.accept_plaintext {
            tracing::warn!(
                "sealing.accept_plaintext is true: plaintext envelopes are opened without authentication, so anyone able to write the database can inject pass-through headers; set it to false once envelopes written while sealing was disabled are gone"
            );
        }
        match settings.scheme {
            SealingScheme::Symmetric => {
                let key_id = required(
                    SealingScheme::Symmetric,
                    symmetric_active,
                    symmetric.is_empty(),
                )?;
                let key = symmetric.get(&key_id).cloned().ok_or_else(|| {
                    SealingConfigError::ActiveKeyNotFound {
                        scheme: SealingScheme::Symmetric,
                        key_id: key_id.clone(),
                    }
                })?;
                SealTarget::Symmetric { key_id, key }
            }
            SealingScheme::Kem => {
                let key_id = required(SealingScheme::Kem, kem_active, kem_recipients.is_empty())?;
                let recipient = kem_recipients.remove(&key_id).ok_or_else(|| {
                    SealingConfigError::ActiveKeyNotFound {
                        scheme: SealingScheme::Kem,
                        key_id: key_id.clone(),
                    }
                })?;
                SealTarget::Kem {
                    key_id,
                    recipient: Arc::new(recipient),
                }
            }
        }
    } else {
        tracing::warn!(
            "sealing is disabled: pass-through headers are stored as plaintext envelopes; set sealing.enabled: true and configure a key to encrypt them"
        );
        SealTarget::Plaintext
    };

    Ok(EnvelopeSealer {
        target,
        symmetric,
        kem: kem_openers,
        accept_plaintext: !settings.enabled || settings.accept_plaintext,
    })
}

fn active_key<V>(
    scheme: SealingScheme,
    active: Option<&KeyId>,
    keys: &BTreeMap<KeyId, V>,
) -> Result<Option<KeyId>, SealingConfigError> {
    match active {
        Some(key_id) if !keys.contains_key(key_id) => Err(SealingConfigError::ActiveKeyNotFound {
            scheme,
            key_id: key_id.clone(),
        }),
        other => Ok(other.cloned()),
    }
}

fn required(
    scheme: SealingScheme,
    active: Option<KeyId>,
    no_keys: bool,
) -> Result<KeyId, SealingConfigError> {
    match active {
        Some(key_id) => Ok(key_id),
        None if no_keys => Err(SealingConfigError::NoKeyConfigured { scheme }),
        None => Err(SealingConfigError::NoActiveKey { scheme }),
    }
}

#[cfg(test)]
mod tests {
    use crate::sealing::content::{aes_256_gcm_seal, hkdf_sha256};
    use crate::sealing::keys::decode_symmetric_key;
    use crate::sealing::sealer::seal_symmetric;
    use crate::sealing::{KeyId, SealedBytes, Sealer};

    const KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const AAD: &[u8] = b"tenant-a/batch_0123456789abcdef0123456789abcdef";
    const PLAINTEXT: &[u8] = b"Authorization: Bearer x";
    const SALT: [u8; 32] = [0x11; 32];
    const NONCE: [u8; 12] = [0x22; 12];
    const GOLDEN: &str = concat!(
        "01010106676f6c64656e",
        "1111111111111111111111111111111111111111111111111111111111111111",
        "222222222222222222222222",
        "fae6bb97cfbfd15b92d8ef864056534a4a68474afbf756",
        "50d0030ba42ca26e707b42570d2281fd",
    );

    fn key_id() -> KeyId {
        KeyId::try_from("golden".to_owned()).unwrap()
    }

    fn golden() -> SealedBytes {
        let key = decode_symmetric_key(&key_id(), KEY_HEX.as_bytes()).unwrap();
        seal_symmetric(&key_id(), &key, &SALT, &NONCE, AAD, PLAINTEXT).unwrap()
    }

    #[test]
    fn symmetric_envelope_is_composed_from_the_known_answer_primitives() {
        let key = decode_symmetric_key(&key_id(), KEY_HEX.as_bytes()).unwrap();
        let mut prefix = vec![1u8, 1, 1, 6];
        prefix.extend_from_slice(b"golden");
        prefix.extend_from_slice(&SALT);
        prefix.extend_from_slice(&NONCE);
        let content_key = hkdf_sha256(
            key.as_slice(),
            Some(&SALT),
            b"batch-gateway sealing v1 symmetric",
        )
        .unwrap();
        let (ciphertext, tag) = aes_256_gcm_seal(
            content_key.as_slice(),
            &NONCE,
            &[prefix.as_slice(), AAD].concat(),
            PLAINTEXT,
        )
        .unwrap();
        let mut expected = prefix;
        expected.extend_from_slice(&ciphertext);
        expected.extend_from_slice(&tag);
        assert_eq!(golden().as_bytes(), expected.as_slice());
    }

    #[test]
    fn symmetric_envelope_matches_the_pinned_bytes() {
        let hex: String = golden()
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(hex, GOLDEN);
    }

    #[test]
    fn pinned_envelope_opens_through_a_built_sealer() {
        let settings: crate::sealing::SealingSettings = serde_json::from_value(serde_json::json!({
            "symmetric": {"active_key": "golden", "keys": [{"id": "golden", "env": "K"}]}
        }))
        .unwrap();
        let sealer = crate::sealing::sealer::build(&settings, &|name: &str| {
            (name == "K").then(|| KEY_HEX.into())
        })
        .unwrap();
        assert_eq!(sealer.open(AAD, &golden()).unwrap(), PLAINTEXT);
    }
}
