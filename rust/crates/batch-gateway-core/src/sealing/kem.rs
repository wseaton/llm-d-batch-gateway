//! Key encapsulation schemes: loading configured KEM keys, encapsulating a content key to a
//! public key, and decapsulating it with the private key.

use std::fmt;
use std::path::Path;

use openssl::bn::BigNumContext;
use openssl::derive::Deriver;
use openssl::ec::{EcGroup, EcKey, EcPoint, PointConversionForm};
use openssl::error::ErrorStack;
use openssl::nid::Nid;
use openssl::pkey::{HasParams, HasPublic, KeyType, PKey, PKeyRef, Private, Public};

use crate::sealing::content::hkdf_sha256;
use crate::sealing::envelope::SchemeId;
use crate::sealing::keys::{EnvLookup, SecretBuf, SecretSource, one_source, read_secret};
use crate::sealing::{
    KemAlgorithm, KemKeySettings, KemUnavailableReason, SealError, SealingConfigError,
};

/// Length in bytes of an uncompressed P-384 point, the ECDH P-384 encapsulation.
pub(crate) const P384_ENC_LEN: usize = 97;

/// First OpenSSL release whose default provider implements ML-KEM.
const ML_KEM_MIN_OPENSSL: i64 = 0x3050_0000;

const ECDH_P384_INFO: &[u8] = b"batch-gateway sealing v1 kem ecdh-p384";

const UNCOMPRESSED_POINT_TAG: u8 = 0x04;

const PKCS8_BEGIN: &str = "-----BEGIN PRIVATE KEY-----";

const PKCS8_END: &str = "-----END PRIVATE KEY-----";

/// A configured KEM key: always usable to seal, usable to open when the private key is present.
pub(crate) struct LoadedKemKey {
    /// The public half, used to seal.
    pub(crate) recipient: KemRecipient,
    /// The private half, used to open.
    pub(crate) opener: Option<KemOpener>,
}

/// The public half of a KEM key.
#[derive(Debug)]
pub(crate) enum KemRecipient {
    /// ECDH over NIST P-384.
    EcdhP384(EcdhP384Recipient),
}

/// The private half of a KEM key.
#[derive(Debug)]
pub(crate) enum KemOpener {
    /// ECDH over NIST P-384.
    EcdhP384(EcdhP384Opener),
}

/// An ECDH P-384 public key with its encoded point.
pub(crate) struct EcdhP384Recipient {
    group: EcGroup,
    public: PKey<Public>,
    public_encoded: Vec<u8>,
}

/// An ECDH P-384 private key with the encoded point of its public key.
pub(crate) struct EcdhP384Opener {
    group: EcGroup,
    private: PKey<Private>,
    public_encoded: Vec<u8>,
}

impl fmt::Debug for EcdhP384Recipient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EcdhP384Recipient")
    }
}

impl fmt::Debug for EcdhP384Opener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EcdhP384Opener(<redacted>)")
    }
}

impl KemRecipient {
    /// The envelope scheme this key seals under.
    pub(crate) fn scheme(&self) -> SchemeId {
        match self {
            Self::EcdhP384(_) => SchemeId::KemEcdhP384,
        }
    }

    /// A fresh content key and the encapsulation that lets the private key holder derive it.
    pub(crate) fn encapsulate(&self) -> Result<(SecretBuf, Vec<u8>), ErrorStack> {
        match self {
            Self::EcdhP384(key) => key.encapsulate(),
        }
    }
}

impl KemOpener {
    /// The envelope scheme this key opens.
    pub(crate) fn scheme(&self) -> SchemeId {
        match self {
            Self::EcdhP384(_) => SchemeId::KemEcdhP384,
        }
    }

    /// The content key encapsulated in `enc`.
    pub(crate) fn decapsulate(&self, enc: &[u8]) -> Result<SecretBuf, SealError> {
        match self {
            Self::EcdhP384(key) => key.decapsulate(enc),
        }
    }
}

impl EcdhP384Recipient {
    fn encapsulate(&self) -> Result<(SecretBuf, Vec<u8>), ErrorStack> {
        let ephemeral = EcKey::generate(&self.group)?;
        let mut ctx = BigNumContext::new()?;
        let enc = ephemeral.public_key().to_bytes(
            &self.group,
            PointConversionForm::UNCOMPRESSED,
            &mut ctx,
        )?;
        let ephemeral = PKey::from_ec_key(ephemeral)?;
        let mut deriver = Deriver::new(&ephemeral)?;
        deriver.set_peer(&self.public)?;
        let shared = SecretBuf::new(deriver.derive_to_vec()?);
        let content_key = ecdh_p384_content_key(&shared, &enc, &self.public_encoded)?;
        Ok((content_key, enc))
    }
}

impl EcdhP384Opener {
    fn decapsulate(&self, enc: &[u8]) -> Result<SecretBuf, SealError> {
        let peer = self.peer(enc)?;
        let shared = Deriver::new(&self.private)
            .and_then(|mut deriver| {
                deriver.set_peer(&peer)?;
                deriver.derive_to_vec()
            })
            .map(SecretBuf::new)
            .map_err(SealError::Backend)?;
        ecdh_p384_content_key(&shared, enc, &self.public_encoded).map_err(SealError::Backend)
    }

    fn peer(&self, enc: &[u8]) -> Result<PKey<Public>, SealError> {
        if enc.first() != Some(&UNCOMPRESSED_POINT_TAG) {
            return Err(SealError::AuthenticationFailed);
        }
        let mut ctx = BigNumContext::new().map_err(SealError::Backend)?;
        let point = EcPoint::from_bytes(&self.group, enc, &mut ctx)
            .map_err(|_| SealError::AuthenticationFailed)?;
        let key = EcKey::from_public_key(&self.group, &point)
            .map_err(|_| SealError::AuthenticationFailed)?;
        key.check_key()
            .map_err(|_| SealError::AuthenticationFailed)?;
        PKey::from_ec_key(key).map_err(SealError::Backend)
    }
}

fn ecdh_p384_content_key(
    shared: &SecretBuf,
    enc: &[u8],
    recipient: &[u8],
) -> Result<SecretBuf, ErrorStack> {
    hkdf_sha256(
        shared.as_slice(),
        None,
        &[ECDH_P384_INFO, enc, recipient].concat(),
    )
}

/// Load one configured KEM key.
pub(crate) fn load(
    settings: &KemKeySettings,
    env: EnvLookup<'_>,
) -> Result<LoadedKemKey, SealingConfigError> {
    let private_source = one_source(
        &settings.id,
        settings.private_key_file.as_deref(),
        settings.private_key_env.as_deref(),
    )?;
    if private_source.is_none() && settings.public_key_file.is_none() {
        return Err(SealingConfigError::KeySourceMissing {
            key_id: settings.id.clone(),
        });
    }
    match settings.algorithm {
        KemAlgorithm::EcdhP384 => load_ecdh_p384(settings, private_source, env),
        KemAlgorithm::MlKem768 | KemAlgorithm::MlKem1024 => {
            Err(ml_kem_unavailable(settings, private_source, env))
        }
    }
}

fn load_ecdh_p384(
    settings: &KemKeySettings,
    private_source: Option<SecretSource<'_>>,
    env: EnvLookup<'_>,
) -> Result<LoadedKemKey, SealingConfigError> {
    let (public, private) = load_pems(settings, private_source, env)?;
    let group = EcGroup::from_curve_name(Nid::SECP384R1).map_err(SealingConfigError::Backend)?;
    let public = match (public, &private) {
        (Some(public), _) => public,
        (None, Some(private)) => public_of(private).map_err(SealingConfigError::Backend)?,
        (None, None) => {
            return Err(SealingConfigError::KeySourceMissing {
                key_id: settings.id.clone(),
            });
        }
    };
    let public_encoded = encode_point(&public, &group).map_err(SealingConfigError::Backend)?;
    let opener = private
        .map(|private| {
            Ok::<_, SealingConfigError>(KemOpener::EcdhP384(EcdhP384Opener {
                group: EcGroup::from_curve_name(Nid::SECP384R1)
                    .map_err(SealingConfigError::Backend)?,
                private,
                public_encoded: public_encoded.clone(),
            }))
        })
        .transpose()?;
    Ok(LoadedKemKey {
        recipient: KemRecipient::EcdhP384(EcdhP384Recipient {
            group,
            public,
            public_encoded,
        }),
        opener,
    })
}

fn public_of(private: &PKeyRef<Private>) -> Result<PKey<Public>, ErrorStack> {
    let ec = private.ec_key()?;
    PKey::from_ec_key(EcKey::from_public_key(ec.group(), ec.public_key())?)
}

fn encode_point<T: HasPublic>(key: &PKeyRef<T>, group: &EcGroup) -> Result<Vec<u8>, ErrorStack> {
    let mut ctx = BigNumContext::new()?;
    key.ec_key()?
        .public_key()
        .to_bytes(group, PointConversionForm::UNCOMPRESSED, &mut ctx)
}

fn ml_kem_unavailable(
    settings: &KemKeySettings,
    private_source: Option<SecretSource<'_>>,
    env: EnvLookup<'_>,
) -> SealingConfigError {
    let reason = if openssl::version::number() < ML_KEM_MIN_OPENSSL {
        KemUnavailableReason::OpenSslTooOld
    } else {
        if let Err(err) = load_pems(settings, private_source, env) {
            return err;
        }
        KemUnavailableReason::NoCrateBinding
    };
    SealingConfigError::KemUnavailable {
        key_id: settings.id.clone(),
        algorithm: settings.algorithm,
        openssl_version: openssl::version::version(),
        reason,
    }
}

type KeyPair = (Option<PKey<Public>>, Option<PKey<Private>>);

fn load_pems(
    settings: &KemKeySettings,
    private_source: Option<SecretSource<'_>>,
    env: EnvLookup<'_>,
) -> Result<KeyPair, SealingConfigError> {
    let public = settings
        .public_key_file
        .as_deref()
        .map(|path| read_public_pem(settings, path))
        .transpose()?;
    let private = private_source
        .map(|source| read_private_pem(settings, source, env))
        .transpose()?;
    if let (Some(public), Some(private)) = (&public, &private)
        && !public.public_eq(private)
    {
        return Err(SealingConfigError::KemKeyMismatch {
            key_id: settings.id.clone(),
        });
    }
    Ok((public, private))
}

fn read_public_pem(
    settings: &KemKeySettings,
    path: &Path,
) -> Result<PKey<Public>, SealingConfigError> {
    let pem = std::fs::read(path).map_err(|source| SealingConfigError::KeyFileRead {
        key_id: settings.id.clone(),
        path: path.to_path_buf(),
        source,
    })?;
    let key =
        PKey::public_key_from_pem(&pem).map_err(|source| SealingConfigError::KemKeyParse {
            key_id: settings.id.clone(),
            source,
        })?;
    check_type(settings, &key)?;
    Ok(key)
}

fn read_private_pem(
    settings: &KemKeySettings,
    source: SecretSource<'_>,
    env: EnvLookup<'_>,
) -> Result<PKey<Private>, SealingConfigError> {
    let pem = read_secret(&settings.id, source, env)?;
    let der = pkcs8_der(pem.as_slice()).ok_or_else(|| SealingConfigError::KemKeyFormat {
        key_id: settings.id.clone(),
    })?;
    let key = PKey::private_key_from_pkcs8(der.as_slice()).map_err(|source| {
        SealingConfigError::KemKeyParse {
            key_id: settings.id.clone(),
            source,
        }
    })?;
    check_type(settings, &key)?;
    if settings.algorithm == KemAlgorithm::EcdhP384 {
        key.ec_key()
            .and_then(|ec| ec.check_key())
            .map_err(|source| SealingConfigError::KemKeyInvalid {
                key_id: settings.id.clone(),
                source,
            })?;
    }
    Ok(key)
}

/// The DER bytes of `pem` when it is exactly one unencrypted PKCS#8 `PRIVATE KEY` block.
fn pkcs8_der(pem: &[u8]) -> Option<SecretBuf> {
    let text = std::str::from_utf8(pem).ok()?.trim();
    let body = text.strip_prefix(PKCS8_BEGIN)?.strip_suffix(PKCS8_END)?;
    if body.contains("-----") {
        return None;
    }
    let base64 = SecretBuf::new(body.bytes().filter(|b| !b.is_ascii_whitespace()).collect());
    let base64 = std::str::from_utf8(base64.as_slice()).ok()?;
    openssl::base64::decode_block(base64)
        .ok()
        .map(SecretBuf::new)
}

fn check_type<T: HasParams>(
    settings: &KemKeySettings,
    key: &PKeyRef<T>,
) -> Result<(), SealingConfigError> {
    let matches = match settings.algorithm {
        KemAlgorithm::EcdhP384 => {
            key.ec_key().ok().and_then(|ec| ec.group().curve_name()) == Some(Nid::SECP384R1)
        }
        KemAlgorithm::MlKem768 => key.is_a(KeyType::ML_KEM_768),
        KemAlgorithm::MlKem1024 => key.is_a(KeyType::ML_KEM_1024),
    };
    if matches {
        Ok(())
    } else {
        Err(SealingConfigError::KemKeyType {
            key_id: settings.id.clone(),
            expected: settings.algorithm,
        })
    }
}
