//! Encryption at rest for secrets the gateway persists, such as captured pass-through headers.
//!
//! A [`Sealer`] turns plaintext into [`SealedBytes`], an opaque, versioned envelope, and opens
//! envelopes back into plaintext. Every call takes associated data (AAD) that the envelope is
//! bound to; opening with different AAD fails. Build one from [`SealingSettings`].
//!
//! # Envelope format, version 1
//!
//! ```text
//! offset  size  field
//! 0       1     format version, 0x01
//! 1       1     key protection scheme: 0x00 plaintext, 0x01 symmetric, 0x02 kem ECDH P-384
//! 2       1     content cipher: 0x00 none (plaintext only), 0x01 AES-256-GCM
//! 3       1     key id length n (0 for plaintext)
//! 4       n     key id, ASCII
//! 4+n     f     scheme fields: symmetric 32-byte HKDF salt; ECDH P-384 97-byte ephemeral point
//! 4+n+f   12    AES-GCM nonce
//! 16+n+f  c     ciphertext, as long as the plaintext
//! end-16  16    AES-GCM tag
//! ```
//!
//! A plaintext envelope is the four header bytes `01 00 00 00` followed by the plaintext; it is
//! neither encrypted nor authenticated and ignores the AAD.
//!
//! For encrypted envelopes the AES-GCM associated data is every envelope byte before the
//! ciphertext (header, key id, scheme fields, nonce) followed by the caller's AAD, so the header
//! and the caller's AAD are both authenticated. Opening dispatches on the header: an envelope
//! opens under any configured key whose scheme and id it names, independent of which key or
//! scheme currently seals.
//!
//! # Schemes
//!
//! * `symmetric`: a keyring of named 256-bit keys. Each envelope draws a fresh 32-byte salt and
//!   uses `HKDF-SHA-256(ikm = keyring key, salt, info = "batch-gateway sealing v1 symmetric")`
//!   as its AES-256-GCM key, so every content key encrypts exactly one message. Two envelopes
//!   share a content key only if their random salts collide, with probability about
//!   `q^2 / 2^257` after `q` seals; the random 96-bit nonce is therefore never reused under one
//!   key, independent of the 2^32 random-nonce limit of NIST SP 800-38D for a single key.
//! * `kem`: a per-envelope content key established by key encapsulation to a configured public
//!   key, so a process holding only public keys seals and only a holder of the private key
//!   opens. The content key is `HKDF-SHA-256(ikm = shared secret, info = label || encapsulation
//!   || recipient public key)`, and the encapsulation is part of the authenticated envelope
//!   prefix. Implemented algorithm: ECDH over NIST P-384 with an ephemeral sender key
//!   (classical). ML-KEM-768 and ML-KEM-1024 (FIPS 203) are accepted in settings and their keys
//!   are loaded and validated, but `build` refuses them with
//!   [`SealingConfigError::KemUnavailable`] until the `openssl` crate exposes
//!   `EVP_PKEY_encapsulate` and `EVP_PKEY_decapsulate` safely.
//!
//! # Origin authentication
//!
//! `symmetric` authenticates origin: only a holder of a keyring key can produce an envelope
//! that opens, so a process that can write the database but holds no key cannot forge one.
//!
//! `kem` provides confidentiality only. Sealing needs nothing but the public key, so anyone who
//! knows it and can write the database can replace an envelope with one of their own that opens
//! and authenticates. Openers must therefore treat the contents of a `kem` envelope as
//! untrusted input; the batch worker forwards only headers on its configured pass-through
//! allowlist and never hop-by-hop or framing headers. Origin authentication for `kem` would
//! come from an authenticated KEM mode, such as HPKE `mode_auth` (RFC 9180) with a sender key
//! held only by the API; it is not implemented.
//!
//! # Post-quantum position
//!
//! The content layer is AES-256-GCM keyed through HKDF-SHA-256. NIST IR 8547 (Transition to
//! Post-Quantum Cryptography Standards) keeps AES-256 approved through the transition, and the
//! NIST PQC Call for Proposals defines its highest security category as at least as hard as key
//! search on AES-256. The `symmetric` scheme involves no public-key step, so its protection
//! rests on those 256-bit symmetric primitives alone. The `kem` scheme over ECDH P-384 is only as
//! strong as P-384, which a cryptographically relevant quantum computer breaks; it becomes
//! post-quantum once an ML-KEM scheme is enabled.
//!
//! # Key material
//!
//! Symmetric keys are read from a file or an environment variable, never from the settings
//! file. Accepted encodings: 64 hexadecimal characters or standard base64 of 32 bytes, with
//! optional surrounding whitespace. A key that is one byte repeated is refused. Generate one
//! with `openssl rand -hex 32 > key && chmod 600 key`. KEM keys are PEM: a SubjectPublicKeyInfo
//! public key file for sealing and, for opening, exactly one unencrypted PKCS#8
//! `-----BEGIN PRIVATE KEY-----` block from a file or an environment variable; SEC1
//! (`BEGIN EC PRIVATE KEY`) and encrypted keys are refused, and P-384 private keys must pass
//! OpenSSL's key check. For P-384,
//! `openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-384 -out kem.key.pem` and
//! `openssl pkey -in kem.key.pem -pubout -out kem.pub.pem`. A key file with any permission
//! bit for others logs a warning, as does one with group bits whose group is not among the
//! process's group ids (read from `/proc/self/status`). Where those ids cannot be read, as
//! outside Linux, group read alone is accepted and only group write or execute warns, so a
//! `0440` Kubernetes Secret volume shared through `fsGroup` stays quiet.
//!
//! # Key rotation
//!
//! An envelope naming a key the opener does not hold fails with [`SealError::UnknownKeyId`],
//! and the batch worker fails that batch rather than retrying. Rotate in this order:
//!
//! 1. Add the new key to every worker (and every other opener) and roll them out.
//! 2. Make it the active key on the API processes.
//! 3. Remove the old key from the openers only once no stored envelope names it.
//!
//! Activating a key on the API before the workers hold it fails every batch created in between.

mod content;
mod envelope;
mod kem;
pub(crate) mod keys;
mod sealer;

use std::borrow::Borrow;
use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;

use openssl::error::ErrorStack;
use serde::Deserialize;

/// Longest accepted key id, in bytes.
const MAX_KEY_ID_LEN: usize = 64;

/// An opaque, versioned, self-describing sealed envelope as stored.
#[derive(Clone, Eq, PartialEq)]
pub struct SealedBytes(Vec<u8>);

impl SealedBytes {
    /// Wrap envelope bytes read back from storage.
    #[must_use]
    pub fn from_stored(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// The envelope bytes to store.
    #[must_use]
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }
}

impl fmt::Debug for SealedBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SealedBytes")
            .field("len", &self.0.len())
            .finish()
    }
}

/// Seals plaintext into envelopes bound to associated data and opens them again.
pub trait Sealer: Send + Sync + fmt::Debug {
    /// Seal `plaintext`, binding the envelope to `aad`.
    ///
    /// # Errors
    ///
    /// [`SealError::Backend`] when OpenSSL fails to draw randomness or encrypt.
    fn seal(&self, aad: &[u8], plaintext: &[u8]) -> Result<SealedBytes, SealError>;

    /// Open `sealed`, which must have been sealed with the same `aad`.
    ///
    /// # Errors
    ///
    /// A [`SealError`] naming why the envelope cannot be opened: unsupported version, scheme or
    /// cipher, malformed bytes, a key id that is not configured, a plaintext envelope that is
    /// not permitted, or failed authentication.
    fn open(&self, aad: &[u8], sealed: &SealedBytes) -> Result<Vec<u8>, SealError>;
}

/// Why a [`SealedBytes`] value is structurally invalid.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MalformedEnvelope {
    /// The envelope ends before a required region.
    #[error("truncated")]
    Truncated,
    /// An encrypted envelope has an empty key id.
    #[error("empty key id")]
    EmptyKeyId,
    /// A plaintext envelope carries a key id.
    #[error("key id on a plaintext envelope")]
    KeyIdOnPlaintext,
    /// The content cipher does not fit the key protection scheme.
    #[error("content cipher does not match the key protection scheme")]
    CipherMismatch,
}

/// Failure to seal or open an envelope. Never contains key or plaintext bytes.
#[derive(Debug, thiserror::Error)]
pub enum SealError {
    /// The envelope, its encapsulation, or the AAD failed authentication.
    #[error("sealed envelope failed authentication")]
    AuthenticationFailed,
    /// The envelope names a key that is not configured for opening under its scheme.
    #[error("sealed envelope key id {key_id:?} is not configured for opening")]
    UnknownKeyId {
        /// The key id as stored in the envelope.
        key_id: String,
    },
    /// The envelope format version is not supported.
    #[error("unsupported sealed envelope format version {0}")]
    UnsupportedVersion(u8),
    /// The key protection scheme is not supported.
    #[error("unsupported sealed envelope key protection scheme {0}")]
    UnsupportedScheme(u8),
    /// The content cipher is not supported.
    #[error("unsupported sealed envelope content cipher {0}")]
    UnsupportedCipher(u8),
    /// The envelope bytes are structurally invalid.
    #[error("malformed sealed envelope: {0}")]
    Malformed(MalformedEnvelope),
    /// The envelope is plaintext and this sealer does not accept plaintext envelopes.
    #[error("plaintext envelope refused; set sealing.accept_plaintext: true to open it")]
    PlaintextNotPermitted,
    /// OpenSSL failed.
    #[error("sealing crypto backend failure")]
    Backend(#[source] ErrorStack),
}

impl SealError {
    /// Whether the same call may succeed when retried: true only for [`SealError::Backend`].
    /// Every other variant describes the envelope or the configured keys and fails again.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Backend(_))
    }
}

/// The name of a configured key, 1 to 64 characters of `A-Z a-z 0-9 . _ -`.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd)]
#[serde(try_from = "String")]
pub struct KeyId(String);

/// A key id that is empty, too long, or contains a character outside `A-Z a-z 0-9 . _ -`.
#[derive(Debug, Eq, PartialEq, thiserror::Error)]
#[error("invalid key id {0:?}: use 1 to 64 characters of A-Z, a-z, 0-9, '.', '_' or '-'")]
pub struct KeyIdError(String);

impl KeyId {
    /// The key id text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn encoded_len(&self) -> u8 {
        u8::try_from(self.0.len()).unwrap_or(u8::MAX)
    }
}

impl TryFrom<String> for KeyId {
    type Error = KeyIdError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let valid = !value.is_empty()
            && value.len() <= MAX_KEY_ID_LEN
            && value
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if valid {
            Ok(Self(value))
        } else {
            Err(KeyIdError(value))
        }
    }
}

impl Borrow<str> for KeyId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for KeyId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Key protection scheme used to seal new envelopes.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum SealingScheme {
    /// Keyring of named 256-bit keys.
    #[default]
    Symmetric,
    /// Key encapsulation to a public key.
    Kem,
}

impl fmt::Display for SealingScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Symmetric => "symmetric",
            Self::Kem => "kem",
        })
    }
}

/// Key encapsulation algorithm of a KEM key.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
pub enum KemAlgorithm {
    /// Ephemeral-static ECDH over NIST P-384 (classical).
    #[serde(rename = "ecdh-p384")]
    EcdhP384,
    /// ML-KEM-768 (FIPS 203).
    #[serde(rename = "ml-kem-768")]
    MlKem768,
    /// ML-KEM-1024 (FIPS 203).
    #[serde(rename = "ml-kem-1024")]
    MlKem1024,
}

impl fmt::Display for KemAlgorithm {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::EcdhP384 => "ECDH P-384",
            Self::MlKem768 => "ML-KEM-768",
            Self::MlKem1024 => "ML-KEM-1024",
        })
    }
}

/// Settings of the `sealing` section.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct SealingSettings {
    /// Whether new envelopes are encrypted. Defaults to true; `false` writes plaintext envelopes.
    pub enabled: bool,
    /// Scheme that seals new envelopes when enabled. Defaults to `symmetric`.
    pub scheme: SealingScheme,
    /// Whether an enabled sealer opens plaintext envelopes written while sealing was disabled.
    /// Defaults to false.
    pub accept_plaintext: bool,
    /// The symmetric keyring.
    pub symmetric: SymmetricSettings,
    /// The KEM keys.
    pub kem: Option<KemSettings>,
}

impl Default for SealingSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            scheme: SealingScheme::Symmetric,
            accept_plaintext: false,
            symmetric: SymmetricSettings::default(),
            kem: None,
        }
    }
}

/// The symmetric keyring: every key opens, the active key seals.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct SymmetricSettings {
    /// Id of the key that seals new envelopes.
    pub active_key: Option<KeyId>,
    /// Keys usable for opening.
    pub keys: Vec<SymmetricKeySettings>,
}

/// One 256-bit keyring key and where to read it; set exactly one of `file` and `env`.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SymmetricKeySettings {
    /// Key id written into envelopes.
    pub id: KeyId,
    /// File holding the key.
    pub file: Option<PathBuf>,
    /// Environment variable holding the key.
    pub env: Option<String>,
}

/// KEM keys: every key with a private half opens, the active key seals.
#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct KemSettings {
    /// Id of the key whose public half seals new envelopes.
    pub active_key: Option<KeyId>,
    /// Configured keys.
    pub keys: Vec<KemKeySettings>,
}

/// One KEM key. A sealing-only process sets `public_key_file`; an opening process sets one of
/// `private_key_file` and `private_key_env`, from which the public key is derived when
/// `public_key_file` is absent.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct KemKeySettings {
    /// Key id written into envelopes.
    pub id: KeyId,
    /// Key encapsulation algorithm.
    pub algorithm: KemAlgorithm,
    /// PEM SubjectPublicKeyInfo file.
    pub public_key_file: Option<PathBuf>,
    /// PEM PKCS#8 private key file.
    pub private_key_file: Option<PathBuf>,
    /// Environment variable holding a PEM PKCS#8 private key.
    pub private_key_env: Option<String>,
}

/// Why a configured KEM algorithm cannot be used.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KemUnavailableReason {
    /// The linked OpenSSL predates 3.5, the first release with ML-KEM.
    OpenSslTooOld,
    /// The linked OpenSSL implements the algorithm, but the `openssl` crate has no safe binding
    /// for `EVP_PKEY_encapsulate` and `EVP_PKEY_decapsulate`.
    NoCrateBinding,
}

impl fmt::Display for KemUnavailableReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::OpenSslTooOld => "ML-KEM needs OpenSSL 3.5 or newer",
            Self::NoCrateBinding => {
                "the openssl crate has no safe EVP_PKEY_encapsulate/EVP_PKEY_decapsulate binding"
            }
        })
    }
}

/// Invalid sealing settings or unusable key material. Never contains key bytes.
#[derive(Debug, thiserror::Error)]
pub enum SealingConfigError {
    /// Sealing is enabled but the sealing scheme has no keys.
    #[error(
        "sealing is enabled with scheme {scheme} but no {scheme} key is configured; add a key under sealing.{scheme}.keys and name it in sealing.{scheme}.active_key, or set sealing.enabled: false to store plaintext"
    )]
    NoKeyConfigured {
        /// The sealing scheme.
        scheme: SealingScheme,
    },
    /// Sealing is enabled and keys are configured, but none is active.
    #[error("sealing.{scheme}.active_key is not set; name one of the configured {scheme} keys")]
    NoActiveKey {
        /// The sealing scheme.
        scheme: SealingScheme,
    },
    /// The active key id names no configured key.
    #[error("sealing.{scheme}.active_key {key_id} is not among the configured {scheme} keys")]
    ActiveKeyNotFound {
        /// The scheme of the keyring.
        scheme: SealingScheme,
        /// The configured active key id.
        key_id: KeyId,
    },
    /// Two keys of one scheme share an id.
    #[error("sealing {scheme} key id {key_id} is configured more than once")]
    DuplicateKeyId {
        /// The scheme of the keyring.
        scheme: SealingScheme,
        /// The repeated key id.
        key_id: KeyId,
    },
    /// A key names no source.
    #[error(
        "sealing key {key_id} has no source; set file or env for a symmetric key, public_key_file, private_key_file or private_key_env for a KEM key"
    )]
    KeySourceMissing {
        /// The key id.
        key_id: KeyId,
    },
    /// A key names both a file and an environment variable.
    #[error("sealing key {key_id} sets both a file and an environment variable; set exactly one")]
    KeySourceConflict {
        /// The key id.
        key_id: KeyId,
    },
    /// A key file cannot be read.
    #[error("sealing key {key_id}: cannot read {}", path.display())]
    KeyFileRead {
        /// The key id.
        key_id: KeyId,
        /// The configured path.
        path: PathBuf,
        /// The I/O failure.
        source: std::io::Error,
    },
    /// A key environment variable is not set.
    #[error("sealing key {key_id}: environment variable {var} is not set")]
    KeyEnvMissing {
        /// The key id.
        key_id: KeyId,
        /// The environment variable name.
        var: String,
    },
    /// A symmetric key is in none of the accepted encodings.
    #[error("sealing key {key_id} is not 64 hex characters or base64 of 32 bytes")]
    KeyEncoding {
        /// The key id.
        key_id: KeyId,
    },
    /// A symmetric key decodes to the wrong length.
    #[error("sealing key {key_id} decodes to {len} bytes; a 256-bit key is 32 bytes")]
    KeyLength {
        /// The key id.
        key_id: KeyId,
        /// The decoded length.
        len: usize,
    },
    /// A symmetric key is one byte repeated 32 times.
    #[error(
        "sealing key {key_id} repeats a single byte; generate a random key with openssl rand -hex 32"
    )]
    KeyWeak {
        /// The key id.
        key_id: KeyId,
    },
    /// A KEM key file is not a PEM key OpenSSL can parse.
    #[error("sealing KEM key {key_id}: cannot parse the PEM key")]
    KemKeyParse {
        /// The key id.
        key_id: KeyId,
        /// The OpenSSL failure.
        source: ErrorStack,
    },
    /// A KEM private key is not a single unencrypted PEM PKCS#8 `PRIVATE KEY` block.
    #[error(
        "sealing KEM key {key_id}: the private key must be one unencrypted PEM PKCS#8 block (-----BEGIN PRIVATE KEY-----); convert it with openssl pkey -in old.pem -out new.pem"
    )]
    KemKeyFormat {
        /// The key id.
        key_id: KeyId,
    },
    /// A KEM private key fails OpenSSL's consistency check.
    #[error("sealing KEM key {key_id}: the private key fails validation")]
    KemKeyInvalid {
        /// The key id.
        key_id: KeyId,
        /// The OpenSSL failure.
        source: ErrorStack,
    },
    /// A KEM key is not of its configured algorithm.
    #[error("sealing KEM key {key_id} is not an {expected} key")]
    KemKeyType {
        /// The key id.
        key_id: KeyId,
        /// The configured algorithm.
        expected: KemAlgorithm,
    },
    /// A KEM public key does not belong to the configured private key.
    #[error("sealing KEM key {key_id}: the public key does not match the private key")]
    KemKeyMismatch {
        /// The key id.
        key_id: KeyId,
    },
    /// A KEM algorithm cannot be used with this build.
    #[error(
        "sealing KEM key {key_id}: {algorithm} is unavailable with {openssl_version}: {reason}"
    )]
    KemUnavailable {
        /// The key id.
        key_id: KeyId,
        /// The configured algorithm.
        algorithm: KemAlgorithm,
        /// The linked OpenSSL version string.
        openssl_version: &'static str,
        /// Why it is unavailable.
        reason: KemUnavailableReason,
    },
    /// OpenSSL failed.
    #[error("sealing crypto backend failure")]
    Backend(#[source] ErrorStack),
}

impl SealingSettings {
    /// Load every configured key and build the sealer. Logs a warning when sealing is disabled.
    ///
    /// # Errors
    ///
    /// A [`SealingConfigError`] when sealing is enabled without a usable active key, when a key
    /// cannot be read, decoded or parsed, or when a configured KEM algorithm is unavailable.
    pub fn build(&self) -> Result<Arc<dyn Sealer>, SealingConfigError> {
        Ok(Arc::new(sealer::build(self, &|name| {
            std::env::var_os(name)
        })?))
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::OsString;
    use std::path::{Path, PathBuf};

    use openssl::ec::{EcGroup, EcKey};
    use openssl::nid::Nid;
    use openssl::pkey::PKey;
    use openssl::symm::Cipher;
    use serde_json::json;

    use crate::sealing::sealer::{self, EnvelopeSealer};
    use crate::sealing::{
        KemAlgorithm, KemUnavailableReason, MalformedEnvelope, SealError, SealedBytes, Sealer,
        SealingConfigError, SealingScheme, SealingSettings,
    };

    const AAD: &[u8] = b"tenant-a/batch_0123456789abcdef0123456789abcdef";
    const PLAINTEXT: &[u8] = b"Authorization: Bearer sk-PLAINTEXT-MARKER";
    const KEY_A_HEX: &str = "4d41524b45524d41524b45524d41524b45524d41524b45524d41524b45524d41";
    const KEY_B_HEX: &str = "a0a1a2a3a4a5a6a7a8a9aaabacadaeafb0b1b2b3b4b5b6b7b8b9babbbcbdbebf";

    struct TestDir(PathBuf);

    impl TestDir {
        fn new() -> Self {
            let mut suffix = [0u8; 8];
            openssl::rand::rand_bytes(&mut suffix).unwrap();
            let path = std::env::temp_dir().join(format!(
                "sealing-test-{}",
                suffix
                    .iter()
                    .map(|b| format!("{b:02x}"))
                    .collect::<String>()
            ));
            std::fs::create_dir(&path).unwrap();
            Self(path)
        }

        fn write(&self, name: &str, bytes: &[u8]) -> PathBuf {
            let path = self.0.join(name);
            std::fs::write(&path, bytes).unwrap();
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
            }
            path
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct EcPair {
        private: PathBuf,
        public: PathBuf,
    }

    fn p384_pair(dir: &TestDir, name: &str) -> EcPair {
        ec_pair(dir, name, Nid::SECP384R1)
    }

    fn ec_pair(dir: &TestDir, name: &str, curve: Nid) -> EcPair {
        let key =
            PKey::from_ec_key(EcKey::generate(&EcGroup::from_curve_name(curve).unwrap()).unwrap())
                .unwrap();
        EcPair {
            private: dir.write(
                &format!("{name}.key.pem"),
                &key.private_key_to_pem_pkcs8().unwrap(),
            ),
            public: dir.write(
                &format!("{name}.pub.pem"),
                &key.public_key_to_pem().unwrap(),
            ),
        }
    }

    fn testdata(name: &str) -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("src/sealing/testdata")
            .join(name)
    }

    fn parse(value: serde_json::Value) -> SealingSettings {
        serde_json::from_value(value).unwrap()
    }

    fn build_env(
        value: serde_json::Value,
        vars: &[(&str, &[u8])],
    ) -> Result<EnvelopeSealer, SealingConfigError> {
        let vars: Vec<(String, OsString)> = vars
            .iter()
            .map(|(name, value)| {
                (
                    (*name).to_owned(),
                    OsString::from(String::from_utf8(value.to_vec()).unwrap()),
                )
            })
            .collect();
        let lookup = move |name: &str| {
            vars.iter()
                .find(|(var, _)| var == name)
                .map(|(_, value)| value.clone())
        };
        sealer::build(&parse(value), &lookup)
    }

    fn build(value: serde_json::Value) -> Result<EnvelopeSealer, SealingConfigError> {
        build_env(value, &[])
    }

    fn symmetric_settings(keys: &[(&str, &Path)], active: &str) -> serde_json::Value {
        json!({
            "symmetric": {
                "active_key": active,
                "keys": keys.iter().map(|(id, path)| json!({"id": id, "file": path})).collect::<Vec<_>>(),
            }
        })
    }

    fn symmetric_sealer(dir: &TestDir) -> EnvelopeSealer {
        let path = dir.write("key-a", KEY_A_HEX.as_bytes());
        build(symmetric_settings(&[("key-a", &path)], "key-a")).unwrap()
    }

    fn kem_settings(id: &str, public: Option<&Path>, private: Option<&Path>) -> serde_json::Value {
        let mut key = json!({"id": id, "algorithm": "ecdh-p384"});
        if let Some(public) = public {
            key["public_key_file"] = json!(public);
        }
        if let Some(private) = private {
            key["private_key_file"] = json!(private);
        }
        json!({"scheme": "kem", "kem": {"active_key": id, "keys": [key]}})
    }

    fn kem_sealer(dir: &TestDir) -> EnvelopeSealer {
        let pair = p384_pair(dir, "kem-a");
        build(kem_settings(
            "kem-a",
            Some(&pair.public),
            Some(&pair.private),
        ))
        .unwrap()
    }

    fn header_len(sealed: &SealedBytes) -> usize {
        4 + usize::from(sealed.as_bytes()[3])
    }

    #[test]
    fn default_settings_are_enabled_and_refuse_to_build_without_a_key() {
        let default = SealingSettings::default();
        assert_eq!(parse(json!({})), default);
        assert!(default.enabled);
        assert!(!default.accept_plaintext);
        assert_eq!(default.scheme, SealingScheme::Symmetric);
        let err = default.build().unwrap_err();
        assert!(
            matches!(
                err,
                SealingConfigError::NoKeyConfigured {
                    scheme: SealingScheme::Symmetric
                }
            ),
            "{err:?}"
        );
        let message = err.to_string();
        assert!(message.contains("sealing.symmetric.keys"), "{message}");
        assert!(
            message.contains("sealing.symmetric.active_key"),
            "{message}"
        );
        assert!(message.contains("sealing.enabled: false"), "{message}");
    }

    #[test]
    fn settings_parse_each_scheme() {
        let symmetric = parse(json!({
            "enabled": true,
            "scheme": "symmetric",
            "accept_plaintext": true,
            "symmetric": {
                "active_key": "k2026-12",
                "keys": [
                    {"id": "k2026-12", "file": "/etc/sealing/k2026-12.key"},
                    {"id": "k2026-06", "env": "SEALING_KEY_2026_06"}
                ]
            }
        }));
        assert!(symmetric.accept_plaintext);
        assert_eq!(
            symmetric.symmetric.active_key.as_ref().unwrap().as_str(),
            "k2026-12"
        );
        assert_eq!(
            symmetric.symmetric.keys[0].file.as_deref(),
            Some(Path::new("/etc/sealing/k2026-12.key"))
        );
        assert_eq!(
            symmetric.symmetric.keys[1].env.as_deref(),
            Some("SEALING_KEY_2026_06")
        );
        assert!(symmetric.kem.is_none());

        let kem = parse(json!({
            "scheme": "kem",
            "kem": {
                "active_key": "w2",
                "keys": [
                    {"id": "w1", "algorithm": "ecdh-p384", "private_key_env": "SEALING_W1"},
                    {"id": "w2", "algorithm": "ml-kem-768", "public_key_file": "/etc/sealing/w2.pub.pem", "private_key_file": "/etc/sealing/w2.key.pem"},
                    {"id": "w3", "algorithm": "ml-kem-1024", "public_key_file": "/etc/sealing/w3.pub.pem"}
                ]
            }
        }));
        assert_eq!(kem.scheme, SealingScheme::Kem);
        let keys = &kem.kem.as_ref().unwrap().keys;
        let algorithms: Vec<KemAlgorithm> = keys.iter().map(|key| key.algorithm).collect();
        assert_eq!(
            algorithms,
            [
                KemAlgorithm::EcdhP384,
                KemAlgorithm::MlKem768,
                KemAlgorithm::MlKem1024
            ]
        );
        assert_eq!(keys[0].private_key_env.as_deref(), Some("SEALING_W1"));
        assert_eq!(
            keys[1].private_key_file.as_deref(),
            Some(Path::new("/etc/sealing/w2.key.pem"))
        );

        let disabled = parse(json!({"enabled": false}));
        assert!(!disabled.enabled);
    }

    #[test]
    fn settings_reject_unknown_fields_and_invalid_values() {
        let cases = [
            ("unknown top-level field", json!({"enable": true})),
            (
                "unknown symmetric field",
                json!({"symmetric": {"active": "k1"}}),
            ),
            (
                "unknown symmetric key field",
                json!({"symmetric": {"keys": [{"id": "k1", "key": "00"}]}}),
            ),
            (
                "inline key material",
                json!({"symmetric": {"keys": [{"id": "k1", "value": "00"}]}}),
            ),
            (
                "unknown kem key field",
                json!({"kem": {"keys": [{"id": "k1", "algorithm": "ecdh-p384", "file": "x"}]}}),
            ),
            (
                "missing kem algorithm",
                json!({"kem": {"keys": [{"id": "k1", "public_key_file": "x"}]}}),
            ),
            (
                "unknown kem algorithm",
                json!({"kem": {"keys": [{"id": "k1", "algorithm": "rsa-oaep"}]}}),
            ),
            ("unknown scheme", json!({"scheme": "rsa"})),
            (
                "empty key id",
                json!({"symmetric": {"keys": [{"id": "", "file": "x"}]}}),
            ),
            (
                "key id with space",
                json!({"symmetric": {"keys": [{"id": "k 1", "file": "x"}]}}),
            ),
            (
                "key id with slash",
                json!({"symmetric": {"active_key": "k/1"}}),
            ),
            (
                "key id too long",
                json!({"symmetric": {"active_key": "k".repeat(65)}}),
            ),
            ("non-boolean enabled", json!({"enabled": "yes"})),
        ];
        for (name, value) in cases {
            assert!(
                serde_json::from_value::<SealingSettings>(value).is_err(),
                "{name}"
            );
        }
        assert!(
            serde_json::from_value::<SealingSettings>(
                json!({"symmetric": {"active_key": "k".repeat(64)}})
            )
            .is_ok()
        );
        assert!(
            serde_json::from_value::<SealingSettings>(
                json!({"symmetric": {"active_key": "Key_2026-12.v1"}})
            )
            .is_ok()
        );
    }

    #[test]
    fn round_trip_per_scheme() {
        let dir = TestDir::new();
        let sealers: [(&str, EnvelopeSealer); 3] = [
            ("symmetric", symmetric_sealer(&dir)),
            ("kem ecdh-p384", kem_sealer(&dir)),
            ("disabled", build(json!({"enabled": false})).unwrap()),
        ];
        let large = vec![0x5a; 64 * 1024];
        for (name, sealer) in &sealers {
            for plaintext in [PLAINTEXT, b"".as_slice(), large.as_slice()] {
                let sealed = sealer.seal(AAD, plaintext).unwrap();
                assert_eq!(sealer.open(AAD, &sealed).unwrap(), plaintext, "{name}");
                let restored = SealedBytes::from_stored(sealed.as_bytes().to_vec());
                assert_eq!(sealer.open(AAD, &restored).unwrap(), plaintext, "{name}");
            }
        }
    }

    #[test]
    fn encrypted_envelopes_do_not_contain_the_plaintext_and_name_their_key() {
        let dir = TestDir::new();
        for (sealer, scheme, key_id) in [
            (symmetric_sealer(&dir), 1u8, "key-a"),
            (kem_sealer(&dir), 2u8, "kem-a"),
        ] {
            let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
            let bytes = sealed.as_bytes();
            assert_eq!(&bytes[..3], &[1, scheme, 1]);
            assert_eq!(&bytes[4..header_len(&sealed)], key_id.as_bytes());
            assert!(!bytes.windows(6).any(|w| w == b"MARKER"));
            let fields = if scheme == 1 { 32 } else { 97 };
            assert_eq!(
                bytes.len(),
                header_len(&sealed) + fields + 12 + PLAINTEXT.len() + 16
            );
        }
    }

    #[test]
    fn wrong_aad_fails_authentication() {
        let dir = TestDir::new();
        for sealer in [symmetric_sealer(&dir), kem_sealer(&dir)] {
            let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
            for aad in [
                b"".as_slice(),
                b"tenant-b/batch_0123456789abcdef0123456789abcdef",
                &AAD[..AAD.len() - 1],
            ] {
                assert!(matches!(
                    sealer.open(aad, &sealed),
                    Err(SealError::AuthenticationFailed)
                ));
            }
            let mut extended = AAD.to_vec();
            extended.push(0);
            assert!(matches!(
                sealer.open(&extended, &sealed),
                Err(SealError::AuthenticationFailed)
            ));
        }
    }

    #[test]
    fn every_single_bit_flip_fails_with_the_error_of_its_region() {
        let dir = TestDir::new();
        for (name, sealer) in [
            ("symmetric", symmetric_sealer(&dir)),
            ("kem", kem_sealer(&dir)),
        ] {
            let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
            let key_id_end = header_len(&sealed);
            for index in 0..sealed.as_bytes().len() {
                for bit in 0..8 {
                    let mut bytes = sealed.as_bytes().to_vec();
                    bytes[index] ^= 1 << bit;
                    let flipped = bytes[index];
                    let result = sealer.open(AAD, &SealedBytes::from_stored(bytes));
                    let ok = match (index, &result) {
                        (0, Err(SealError::UnsupportedVersion(v))) => *v == flipped,
                        (1, Err(SealError::Malformed(MalformedEnvelope::CipherMismatch))) => {
                            flipped == 0
                        }
                        (1, Err(SealError::UnsupportedScheme(v))) => *v == flipped,
                        (2, Err(SealError::Malformed(MalformedEnvelope::CipherMismatch))) => {
                            flipped == 0
                        }
                        (2, Err(SealError::UnsupportedCipher(v))) => *v == flipped,
                        (3, Err(SealError::Malformed(MalformedEnvelope::EmptyKeyId))) => {
                            flipped == 0
                        }
                        (
                            3,
                            Err(
                                SealError::Malformed(MalformedEnvelope::Truncated)
                                | SealError::UnknownKeyId { .. },
                            ),
                        ) => flipped != 0,
                        (i, Err(SealError::UnknownKeyId { .. })) => (4..key_id_end).contains(&i),
                        (i, Err(SealError::AuthenticationFailed)) => i >= key_id_end,
                        _ => false,
                    };
                    assert!(ok, "{name}: byte {index} bit {bit} gave {result:?}");
                }
            }
        }
    }

    #[test]
    fn truncated_and_oversized_envelopes_fail() {
        let dir = TestDir::new();
        for (name, sealer) in [
            ("symmetric", symmetric_sealer(&dir)),
            ("kem", kem_sealer(&dir)),
        ] {
            let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
            let bytes = sealed.as_bytes();
            let minimum = bytes.len() - PLAINTEXT.len();
            for len in 0..bytes.len() {
                let result = sealer.open(AAD, &SealedBytes::from_stored(bytes[..len].to_vec()));
                if len < minimum {
                    assert!(
                        matches!(
                            result,
                            Err(SealError::Malformed(MalformedEnvelope::Truncated))
                        ),
                        "{name} len {len}: {result:?}"
                    );
                } else {
                    assert!(
                        matches!(result, Err(SealError::AuthenticationFailed)),
                        "{name} len {len}: {result:?}"
                    );
                }
            }
            for extra in [1usize, 16, 1024 * 1024] {
                let mut longer = bytes.to_vec();
                longer.extend(std::iter::repeat_n(0u8, extra));
                assert!(
                    matches!(
                        sealer.open(AAD, &SealedBytes::from_stored(longer)),
                        Err(SealError::AuthenticationFailed)
                    ),
                    "{name} +{extra}"
                );
            }
        }
    }

    #[test]
    fn two_seals_of_the_same_plaintext_differ() {
        let dir = TestDir::new();
        for sealer in [symmetric_sealer(&dir), kem_sealer(&dir)] {
            let first = sealer.seal(AAD, PLAINTEXT).unwrap();
            let second = sealer.seal(AAD, PLAINTEXT).unwrap();
            assert_ne!(first, second);
            let fields_start = header_len(&first);
            assert_ne!(
                first.as_bytes()[fields_start..],
                second.as_bytes()[fields_start..]
            );
            assert_eq!(
                first.as_bytes()[..fields_start],
                second.as_bytes()[..fields_start]
            );
        }
    }

    #[test]
    fn key_rotation_keeps_configured_keys_readable() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());
        let b = dir.write("b.key", KEY_B_HEX.as_bytes());

        let only_a = build(symmetric_settings(&[("key-a", &a)], "key-a")).unwrap();
        let sealed_a = only_a.seal(AAD, PLAINTEXT).unwrap();

        let a_and_b = build(symmetric_settings(&[("key-a", &a), ("key-b", &b)], "key-b")).unwrap();
        let sealed_b = a_and_b.seal(AAD, PLAINTEXT).unwrap();
        assert_eq!(&sealed_b.as_bytes()[4..9], b"key-b");
        assert_eq!(a_and_b.open(AAD, &sealed_a).unwrap(), PLAINTEXT);
        assert_eq!(a_and_b.open(AAD, &sealed_b).unwrap(), PLAINTEXT);
        assert!(
            matches!(only_a.open(AAD, &sealed_b), Err(SealError::UnknownKeyId { key_id }) if key_id == "key-b")
        );

        let only_b = build(symmetric_settings(&[("key-b", &b)], "key-b")).unwrap();
        assert_eq!(only_b.open(AAD, &sealed_b).unwrap(), PLAINTEXT);
        assert!(
            matches!(only_b.open(AAD, &sealed_a), Err(SealError::UnknownKeyId { key_id }) if key_id == "key-a")
        );

        let renamed = build(symmetric_settings(&[("key-a", &b)], "key-a")).unwrap();
        assert!(matches!(
            renamed.open(AAD, &sealed_a),
            Err(SealError::AuthenticationFailed)
        ));
    }

    #[test]
    fn switching_schemes_keeps_old_envelopes_readable() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());
        let pair = p384_pair(&dir, "w1");
        let symmetric_only = build(symmetric_settings(&[("key-a", &a)], "key-a")).unwrap();
        let sealed_symmetric = symmetric_only.seal(AAD, PLAINTEXT).unwrap();

        let mut both = kem_settings("w1", None, Some(&pair.private));
        both["symmetric"] = json!({"keys": [{"id": "key-a", "file": a}]});
        let kem_with_old_keyring = build(both).unwrap();
        let sealed_kem = kem_with_old_keyring.seal(AAD, PLAINTEXT).unwrap();
        assert_eq!(sealed_kem.as_bytes()[1], 2);
        assert_eq!(
            kem_with_old_keyring.open(AAD, &sealed_symmetric).unwrap(),
            PLAINTEXT
        );
        assert_eq!(
            kem_with_old_keyring.open(AAD, &sealed_kem).unwrap(),
            PLAINTEXT
        );
        assert!(
            matches!(symmetric_only.open(AAD, &sealed_kem), Err(SealError::UnknownKeyId { key_id }) if key_id == "w1")
        );
    }

    #[test]
    fn kem_public_key_seals_and_only_the_private_key_opens() {
        let dir = TestDir::new();
        let pair = p384_pair(&dir, "w1");
        let other = p384_pair(&dir, "w1-other");
        let api = build(kem_settings("w1", Some(&pair.public), None)).unwrap();
        let worker = build(kem_settings("w1", None, Some(&pair.private))).unwrap();
        let impostor = build(kem_settings("w1", None, Some(&other.private))).unwrap();

        let sealed = api.seal(AAD, PLAINTEXT).unwrap();
        assert!(
            matches!(api.open(AAD, &sealed), Err(SealError::UnknownKeyId { key_id }) if key_id == "w1")
        );
        assert_eq!(worker.open(AAD, &sealed).unwrap(), PLAINTEXT);
        assert!(matches!(
            impostor.open(AAD, &sealed),
            Err(SealError::AuthenticationFailed)
        ));

        let from_worker = worker.seal(AAD, PLAINTEXT).unwrap();
        assert_eq!(worker.open(AAD, &from_worker).unwrap(), PLAINTEXT);
    }

    #[test]
    fn kem_rejects_invalid_encapsulations() {
        let dir = TestDir::new();
        let sealer = kem_sealer(&dir);
        let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
        let start = header_len(&sealed);
        let encapsulations: [(&str, Vec<u8>); 4] = [
            ("compressed form tag", {
                let mut e = sealed.as_bytes()[start..start + 97].to_vec();
                e[0] = 0x02;
                e
            }),
            ("point at infinity", vec![0; 97]),
            ("off-curve point", {
                let mut e = vec![0x04];
                e.extend([0x01; 96]);
                e
            }),
            ("second off-curve point", vec![0x04; 97]),
        ];
        for (name, enc) in encapsulations {
            let mut bytes = sealed.as_bytes().to_vec();
            bytes[start..start + 97].copy_from_slice(&enc);
            assert!(
                matches!(
                    sealer.open(AAD, &SealedBytes::from_stored(bytes)),
                    Err(SealError::AuthenticationFailed)
                ),
                "{name}"
            );
        }
    }

    #[test]
    fn disabled_mode_writes_plaintext_envelopes_that_enabled_sealers_refuse_by_default() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());

        let disabled = build(json!({"enabled": false})).unwrap();
        let plain = disabled.seal(AAD, PLAINTEXT).unwrap();
        assert_eq!(&plain.as_bytes()[..4], &[1, 0, 0, 0]);
        assert_eq!(&plain.as_bytes()[4..], PLAINTEXT);
        assert_eq!(disabled.open(AAD, &plain).unwrap(), PLAINTEXT);
        assert_eq!(disabled.open(b"other aad", &plain).unwrap(), PLAINTEXT);

        let refusing = build(symmetric_settings(&[("key-a", &a)], "key-a")).unwrap();
        let err = refusing.open(AAD, &plain).unwrap_err();
        assert!(matches!(err, SealError::PlaintextNotPermitted));
        assert!(err.to_string().contains("sealing.accept_plaintext"));

        let mut accepting_settings = symmetric_settings(&[("key-a", &a)], "key-a");
        accepting_settings["accept_plaintext"] = json!(true);
        let accepting = build(accepting_settings).unwrap();
        assert_eq!(accepting.open(AAD, &plain).unwrap(), PLAINTEXT);
        let sealed = accepting.seal(AAD, PLAINTEXT).unwrap();
        assert_eq!(sealed.as_bytes()[1], 1);

        let mut disabled_with_keys = symmetric_settings(&[("key-a", &a)], "key-a");
        disabled_with_keys["enabled"] = json!(false);
        let disabled_with_keys = build(disabled_with_keys).unwrap();
        assert_eq!(disabled_with_keys.open(AAD, &sealed).unwrap(), PLAINTEXT);
        assert_eq!(
            disabled_with_keys.seal(AAD, PLAINTEXT).unwrap().as_bytes()[1],
            0
        );

        assert!(build(json!({"enabled": false, "scheme": "kem"})).is_ok());
    }

    #[test]
    fn key_files_and_variables_load_in_each_accepted_encoding() {
        let dir = TestDir::new();
        let raw: Vec<u8> = (0x80u8..0xa0).collect();
        let hex: String = raw.iter().map(|b| format!("{b:02x}")).collect();
        let base64 = openssl::base64::encode_block(&raw);
        let reference = build(symmetric_settings(
            &[("k", &dir.write("reference", hex.as_bytes()))],
            "k",
        ))
        .unwrap();
        let sealed = reference.seal(AAD, PLAINTEXT).unwrap();
        let raw_file = build(symmetric_settings(&[("k", &dir.write("raw", &raw))], "k"));
        assert!(
            matches!(raw_file, Err(SealingConfigError::KeyEncoding { .. })),
            "raw key bytes are refused: {raw_file:?}"
        );
        let files: [(&str, Vec<u8>); 5] = [
            ("hex", hex.clone().into_bytes()),
            ("hex newline", format!("{hex}\n").into_bytes()),
            ("uppercase hex", hex.to_uppercase().into_bytes()),
            ("base64", base64.clone().into_bytes()),
            ("base64 whitespace", format!(" {base64}\r\n").into_bytes()),
        ];
        for (name, contents) in files {
            let sealer = build(symmetric_settings(
                &[("k", &dir.write(name, &contents))],
                "k",
            ))
            .unwrap();
            assert_eq!(sealer.open(AAD, &sealed).unwrap(), PLAINTEXT, "{name}");
        }
        for (name, value) in [("hex", hex.as_bytes()), ("base64", base64.as_bytes())] {
            let sealer = build_env(
                json!({"symmetric": {"active_key": "k", "keys": [{"id": "k", "env": "SEALING_TEST_KEY"}]}}),
                &[("SEALING_TEST_KEY", value)],
            )
            .unwrap();
            assert_eq!(sealer.open(AAD, &sealed).unwrap(), PLAINTEXT, "env {name}");
        }
    }

    #[test]
    fn kem_private_key_loads_from_an_environment_variable() {
        let dir = TestDir::new();
        let pair = p384_pair(&dir, "w1");
        let pem = std::fs::read(&pair.private).unwrap();
        let api = build(kem_settings("w1", Some(&pair.public), None)).unwrap();
        let sealed = api.seal(AAD, PLAINTEXT).unwrap();
        let worker = build_env(
            json!({"scheme": "kem", "kem": {"active_key": "w1", "keys": [{"id": "w1", "algorithm": "ecdh-p384", "private_key_env": "SEALING_W1"}]}}),
            &[("SEALING_W1", &pem)],
        )
        .unwrap();
        assert_eq!(worker.open(AAD, &sealed).unwrap(), PLAINTEXT);
    }

    #[test]
    fn every_config_error_is_reported() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());
        let short = dir.write("short.key", &KEY_A_HEX.as_bytes()[..62]);
        let base64_16 = dir.write("b64-16.key", b"AAECAwQFBgcICQoLDA0ODw==");
        let garbage = dir.write(
            "garbage.pem",
            b"-----BEGIN PUBLIC KEY-----\nnope\n-----END PUBLIC KEY-----\n",
        );
        let missing = dir.0.join("missing.key");
        let pair = p384_pair(&dir, "w1");
        let other = p384_pair(&dir, "w2");
        let p256 = ec_pair(&dir, "p256", Nid::X9_62_PRIME256V1);
        let weak = dir.write("weak.key", "ab".repeat(32).as_bytes());
        let raw = dir.write("raw.key", &(0x80u8..0xa0).collect::<Vec<u8>>());
        let p384 = EcGroup::from_curve_name(Nid::SECP384R1).unwrap();
        let ec = PKey::from_ec_key(EcKey::generate(&p384).unwrap()).unwrap();
        let sec1 = dir.write(
            "sec1.key.pem",
            &ec.ec_key().unwrap().private_key_to_pem().unwrap(),
        );
        let encrypted = dir.write(
            "encrypted.key.pem",
            &ec.private_key_to_pem_pkcs8_passphrase(Cipher::aes_256_cbc(), b"passphrase")
                .unwrap(),
        );
        let pkcs8 = ec.private_key_to_pem_pkcs8().unwrap();
        let two_blocks = dir.write("two.key.pem", &[pkcs8.as_slice(), &pkcs8].concat());
        let unrelated_public = EcKey::generate(&p384).unwrap();
        let inconsistent = dir.write(
            "inconsistent.key.pem",
            &PKey::from_ec_key(
                EcKey::from_private_components(
                    &p384,
                    ec.ec_key().unwrap().private_key(),
                    unrelated_public.public_key(),
                )
                .unwrap(),
            )
            .unwrap()
            .private_key_to_pem_pkcs8()
            .unwrap(),
        );
        let kem_key = |extra: serde_json::Value| {
            let mut key = json!({"id": "w1", "algorithm": "ecdh-p384"});
            for (k, v) in extra.as_object().unwrap() {
                key[k] = v.clone();
            }
            json!({"scheme": "kem", "kem": {"active_key": "w1", "keys": [key]}})
        };

        type Expected = fn(&SealingConfigError) -> bool;
        let cases: Vec<(&str, serde_json::Value, Expected)> = vec![
            ("no symmetric key", json!({}), |e| {
                matches!(
                    e,
                    SealingConfigError::NoKeyConfigured {
                        scheme: SealingScheme::Symmetric
                    }
                )
            }),
            ("no kem section", json!({"scheme": "kem"}), |e| {
                matches!(
                    e,
                    SealingConfigError::NoKeyConfigured {
                        scheme: SealingScheme::Kem
                    }
                )
            }),
            (
                "empty kem keys",
                json!({"scheme": "kem", "kem": {"keys": []}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::NoKeyConfigured {
                            scheme: SealingScheme::Kem
                        }
                    )
                },
            ),
            (
                "kem disabled scheme still has no key",
                json!({"scheme": "kem", "symmetric": {"active_key": "a", "keys": [{"id": "a", "file": a}]}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::NoKeyConfigured {
                            scheme: SealingScheme::Kem
                        }
                    )
                },
            ),
            (
                "no active symmetric key",
                json!({"symmetric": {"keys": [{"id": "a", "file": a}]}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::NoActiveKey {
                            scheme: SealingScheme::Symmetric
                        }
                    )
                },
            ),
            (
                "no active kem key",
                json!({"scheme": "kem", "kem": {"keys": [{"id": "w1", "algorithm": "ecdh-p384", "public_key_file": pair.public}]}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::NoActiveKey {
                            scheme: SealingScheme::Kem
                        }
                    )
                },
            ),
            (
                "active symmetric key not found",
                json!({"symmetric": {"active_key": "b", "keys": [{"id": "a", "file": a}]}}),
                |e| matches!(e, SealingConfigError::ActiveKeyNotFound { scheme: SealingScheme::Symmetric, key_id } if key_id.as_str() == "b"),
            ),
            (
                "active kem key not found while sealing symmetric",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": a}]}, "kem": {"active_key": "zz", "keys": []}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::ActiveKeyNotFound {
                            scheme: SealingScheme::Kem,
                            ..
                        }
                    )
                },
            ),
            (
                "active key not found while disabled",
                json!({"enabled": false, "symmetric": {"active_key": "b"}}),
                |e| matches!(e, SealingConfigError::ActiveKeyNotFound { .. }),
            ),
            (
                "duplicate symmetric key",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": a}, {"id": "a", "file": a}]}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::DuplicateKeyId {
                            scheme: SealingScheme::Symmetric,
                            ..
                        }
                    )
                },
            ),
            (
                "duplicate kem key",
                json!({"scheme": "kem", "kem": {"active_key": "w1", "keys": [{"id": "w1", "algorithm": "ecdh-p384", "public_key_file": pair.public}, {"id": "w1", "algorithm": "ecdh-p384", "public_key_file": other.public}]}}),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::DuplicateKeyId {
                            scheme: SealingScheme::Kem,
                            ..
                        }
                    )
                },
            ),
            (
                "symmetric key without source",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a"}]}}),
                |e| matches!(e, SealingConfigError::KeySourceMissing { .. }),
            ),
            ("kem key without source", kem_key(json!({})), |e| {
                matches!(e, SealingConfigError::KeySourceMissing { .. })
            }),
            (
                "symmetric key with two sources",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": a, "env": "X"}]}}),
                |e| matches!(e, SealingConfigError::KeySourceConflict { .. }),
            ),
            (
                "kem private key with two sources",
                kem_key(json!({"private_key_file": pair.private, "private_key_env": "X"})),
                |e| matches!(e, SealingConfigError::KeySourceConflict { .. }),
            ),
            (
                "missing key file",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": missing}]}}),
                |e| matches!(e, SealingConfigError::KeyFileRead { path, .. } if path.ends_with("missing.key")),
            ),
            (
                "missing kem public key file",
                kem_key(json!({"public_key_file": missing})),
                |e| matches!(e, SealingConfigError::KeyFileRead { .. }),
            ),
            (
                "missing kem private key file",
                kem_key(json!({"private_key_file": missing})),
                |e| matches!(e, SealingConfigError::KeyFileRead { .. }),
            ),
            (
                "missing env var",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "env": "SEALING_UNSET"}]}}),
                |e| matches!(e, SealingConfigError::KeyEnvMissing { var, .. } if var == "SEALING_UNSET"),
            ),
            (
                "missing kem env var",
                kem_key(json!({"private_key_env": "SEALING_UNSET"})),
                |e| matches!(e, SealingConfigError::KeyEnvMissing { .. }),
            ),
            (
                "bad key encoding",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": short}]}}),
                |e| matches!(e, SealingConfigError::KeyEncoding { .. }),
            ),
            (
                "bad key length",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": base64_16}]}}),
                |e| matches!(e, SealingConfigError::KeyLength { len: 16, .. }),
            ),
            (
                "one repeated byte",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": weak}]}}),
                |e| matches!(e, SealingConfigError::KeyWeak { key_id } if key_id.as_str() == "a"),
            ),
            (
                "raw key bytes",
                json!({"symmetric": {"active_key": "a", "keys": [{"id": "a", "file": raw}]}}),
                |e| matches!(e, SealingConfigError::KeyEncoding { .. }),
            ),
            (
                "unparsable kem key",
                kem_key(json!({"public_key_file": garbage})),
                |e| matches!(e, SealingConfigError::KemKeyParse { .. }),
            ),
            (
                "symmetric key file as kem key",
                kem_key(json!({"private_key_file": a})),
                |e| matches!(e, SealingConfigError::KemKeyFormat { .. }),
            ),
            (
                "public key as kem private key",
                kem_key(json!({"private_key_file": pair.public})),
                |e| matches!(e, SealingConfigError::KemKeyFormat { .. }),
            ),
            (
                "sec1 kem private key",
                kem_key(json!({"private_key_file": sec1})),
                |e| matches!(e, SealingConfigError::KemKeyFormat { .. }),
            ),
            (
                "encrypted pkcs8 kem private key",
                kem_key(json!({"private_key_file": encrypted})),
                |e| matches!(e, SealingConfigError::KemKeyFormat { .. }),
            ),
            (
                "two pkcs8 blocks",
                kem_key(json!({"private_key_file": two_blocks})),
                |e| matches!(e, SealingConfigError::KemKeyFormat { .. }),
            ),
            (
                "private scalar does not match the embedded public point",
                kem_key(json!({"private_key_file": inconsistent})),
                |e| matches!(e, SealingConfigError::KemKeyInvalid { key_id, .. } if key_id.as_str() == "w1"),
            ),
            (
                "p-256 public key as ecdh-p384",
                kem_key(json!({"public_key_file": p256.public})),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::KemKeyType {
                            expected: KemAlgorithm::EcdhP384,
                            ..
                        }
                    )
                },
            ),
            (
                "p-256 private key as ecdh-p384",
                kem_key(json!({"private_key_file": p256.private})),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::KemKeyType {
                            expected: KemAlgorithm::EcdhP384,
                            ..
                        }
                    )
                },
            ),
            (
                "ml-kem public key as ecdh-p384",
                kem_key(json!({"public_key_file": testdata("mlkem768.pub.pem")})),
                |e| {
                    matches!(
                        e,
                        SealingConfigError::KemKeyType { .. }
                            | SealingConfigError::KemKeyParse { .. }
                    )
                },
            ),
            (
                "mismatched kem pair",
                kem_key(json!({"public_key_file": pair.public, "private_key_file": other.private})),
                |e| matches!(e, SealingConfigError::KemKeyMismatch { .. }),
            ),
            (
                "ml-kem key",
                json!({"scheme": "kem", "kem": {"active_key": "m", "keys": [{"id": "m", "algorithm": "ml-kem-768", "public_key_file": testdata("mlkem768.pub.pem")}]}}),
                |e| matches!(e, SealingConfigError::KemUnavailable { .. }),
            ),
        ];
        for (name, value, expected) in cases {
            let err = build(value).expect_err(name);
            assert!(expected(&err), "{name}: {err:?}");
            let message = err.to_string();
            assert!(!message.contains("4d41"), "{name}: {message}");
        }
    }

    #[test]
    fn ml_kem_keys_report_their_typed_unavailability() {
        let linked = openssl::version::version();
        let supports_ml_kem = openssl::version::number() >= 0x3050_0000;
        let expected_reason = if supports_ml_kem {
            KemUnavailableReason::NoCrateBinding
        } else {
            KemUnavailableReason::OpenSslTooOld
        };
        println!(
            "ML-KEM path: linked {linked}; {} -> expecting KemUnavailable({expected_reason:?})",
            if supports_ml_kem {
                "OpenSSL provides ML-KEM, keys are parsed and type-checked"
            } else {
                "OpenSSL predates ML-KEM"
            }
        );
        for (algorithm, name, expected_algorithm) in [
            ("ml-kem-768", "mlkem768", KemAlgorithm::MlKem768),
            ("ml-kem-1024", "mlkem1024", KemAlgorithm::MlKem1024),
        ] {
            let public = testdata(&format!("{name}.pub.pem"));
            let private = testdata(&format!("{name}.key.pem"));
            let configs = [
                ("public only", json!({"public_key_file": public})),
                ("private only", json!({"private_key_file": private})),
                (
                    "both",
                    json!({"public_key_file": public, "private_key_file": private}),
                ),
            ];
            for (shape, files) in configs {
                let mut key = json!({"id": "pq1", "algorithm": algorithm});
                for (k, v) in files.as_object().unwrap() {
                    key[k] = v.clone();
                }
                let err =
                    build(json!({"scheme": "kem", "kem": {"active_key": "pq1", "keys": [key]}}))
                        .unwrap_err();
                let SealingConfigError::KemUnavailable {
                    key_id,
                    algorithm,
                    openssl_version,
                    reason,
                } = &err
                else {
                    panic!("{name} {shape}: {err:?}");
                };
                assert_eq!(key_id.as_str(), "pq1");
                assert_eq!(*algorithm, expected_algorithm);
                assert_eq!(*openssl_version, linked);
                assert_eq!(*reason, expected_reason);
                let message = err.to_string();
                assert!(
                    message.contains(&expected_algorithm.to_string()),
                    "{message}"
                );
                assert!(message.contains(linked), "{message}");
                println!("ML-KEM path: {name} {shape}: {message}");
            }
        }
        if supports_ml_kem {
            let wrong_size = build(json!({"scheme": "kem", "kem": {"active_key": "pq1", "keys": [
                {"id": "pq1", "algorithm": "ml-kem-1024", "public_key_file": testdata("mlkem768.pub.pem")}
            ]}}))
            .unwrap_err();
            assert!(
                matches!(
                    wrong_size,
                    SealingConfigError::KemKeyType {
                        expected: KemAlgorithm::MlKem1024,
                        ..
                    }
                ),
                "{wrong_size:?}"
            );
            let mismatched = build(json!({"scheme": "kem", "kem": {"active_key": "pq1", "keys": [
                {"id": "pq1", "algorithm": "ml-kem-768", "public_key_file": testdata("mlkem768.pub.pem"), "private_key_file": testdata("mlkem1024.key.pem")}
            ]}}))
            .unwrap_err();
            assert!(
                matches!(
                    mismatched,
                    SealingConfigError::KemKeyType {
                        expected: KemAlgorithm::MlKem768,
                        ..
                    }
                ),
                "{mismatched:?}"
            );
        }
    }

    #[test]
    fn debug_output_never_contains_secret_bytes() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());
        let pair = p384_pair(&dir, "w1");
        let private_pem = std::fs::read_to_string(&pair.private).unwrap();
        let private_body = private_pem.lines().nth(1).unwrap().to_owned();
        let mut settings = symmetric_settings(&[("key-a", &a)], "key-a");
        settings["kem"] = json!({"keys": [{"id": "w1", "algorithm": "ecdh-p384", "private_key_file": pair.private}]});
        let parsed = parse(settings.clone());
        let symmetric: std::sync::Arc<dyn Sealer> = std::sync::Arc::new(build(settings).unwrap());
        let kem: std::sync::Arc<dyn Sealer> = std::sync::Arc::new(kem_sealer(&dir));
        let sealed = symmetric.seal(AAD, PLAINTEXT).unwrap();
        let rendered = [
            format!("{symmetric:?}"),
            format!("{kem:?}"),
            format!("{sealed:?}"),
            format!("{parsed:?}"),
            format!("{:?}", symmetric.open(b"wrong", &sealed).unwrap_err()),
            format!(
                "{:?}",
                symmetric
                    .open(AAD, &SealedBytes::from_stored(vec![1, 1, 1, 0]))
                    .unwrap_err()
            ),
        ];
        assert_eq!(
            rendered[2],
            format!("SealedBytes {{ len: {} }}", sealed.as_bytes().len())
        );
        for text in rendered {
            for secret in [
                "MARKER",
                "4d41524b",
                "77, 65, 82",
                "PLAINTEXT",
                private_body.as_str(),
            ] {
                assert!(!text.contains(secret), "{secret:?} in {text}");
            }
        }
    }

    #[test]
    fn accepting_plaintext_while_sealing_warns_at_build() {
        let dir = TestDir::new();
        let a = dir.write("a.key", KEY_A_HEX.as_bytes());
        let warning = "sealing.accept_plaintext is true";
        let mut accepting = symmetric_settings(&[("key-a", &a)], "key-a");
        accepting["accept_plaintext"] = json!(true);
        let cases = [
            ("enabled, accepting plaintext", accepting, 1),
            (
                "enabled, refusing plaintext",
                symmetric_settings(&[("key-a", &a)], "key-a"),
                0,
            ),
            (
                "disabled, accepting plaintext",
                json!({"enabled": false, "accept_plaintext": true}),
                0,
            ),
        ];
        for (name, settings, expected) in cases {
            let (logs, _guard) = crate::test_logs::Logs::capture();
            build(settings).unwrap();
            let lines = logs.lines_with(warning);
            assert_eq!(lines.len(), expected, "{name}: {}", logs.text());
            assert!(lines.iter().all(|line| line.contains("WARN")), "{lines:?}");
            assert!(!logs.text().contains("4d41"), "{name}");
        }
    }

    #[test]
    fn only_backend_failures_are_transient() {
        let dir = TestDir::new();
        let sealer = symmetric_sealer(&dir);
        let sealed = sealer.seal(AAD, PLAINTEXT).unwrap();
        assert!(SealError::Backend(openssl::error::ErrorStack::get()).is_transient());
        let permanent = [
            sealer.open(b"other", &sealed).unwrap_err(),
            kem_sealer(&dir).open(AAD, &sealed).unwrap_err(),
            sealer
                .open(AAD, &SealedBytes::from_stored(vec![9]))
                .unwrap_err(),
            sealer
                .open(AAD, &SealedBytes::from_stored(vec![1, 0, 0, 0]))
                .unwrap_err(),
            sealer
                .open(AAD, &SealedBytes::from_stored(vec![1, 1]))
                .unwrap_err(),
        ];
        for error in permanent {
            assert!(!error.is_transient(), "{error:?}");
        }
    }
}
