//! Secret key material: wiped buffers, key sources, and symmetric key decoding.

use std::ffi::OsString;
use std::fmt;
use std::path::Path;

use crate::sealing::content::KEY_LEN;
use crate::sealing::{KeyId, SealingConfigError};

/// Longest key text accepted for decoding, in bytes.
const MAX_KEY_TEXT_LEN: usize = 4096;

/// Lookup of environment variables by name.
pub(crate) type EnvLookup<'a> = &'a dyn Fn(&str) -> Option<OsString>;

/// Secret bytes overwritten with zeros on drop, never printed.
pub(crate) struct SecretBuf(Vec<u8>);

impl SecretBuf {
    /// Take ownership of secret bytes.
    pub(crate) fn new(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }

    /// A zero-filled buffer of `len` bytes.
    pub(crate) fn zeroed(len: usize) -> Self {
        Self(vec![0; len])
    }

    /// The secret bytes.
    pub(crate) fn as_slice(&self) -> &[u8] {
        &self.0
    }

    /// The secret bytes, writable.
    pub(crate) fn as_mut_slice(&mut self) -> &mut [u8] {
        &mut self.0
    }
}

impl Drop for SecretBuf {
    fn drop(&mut self) {
        self.0.fill(0);
        std::hint::black_box(&self.0);
    }
}

impl fmt::Debug for SecretBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretBuf(<redacted>)")
    }
}

/// A validated 256-bit keyring key.
#[derive(Debug)]
pub(crate) struct SymmetricKey(SecretBuf);

impl SymmetricKey {
    /// The key bytes.
    pub(crate) fn as_slice(&self) -> &[u8] {
        self.0.as_slice()
    }
}

/// Where a secret is read from.
#[derive(Clone, Copy, Debug)]
pub(crate) enum SecretSource<'a> {
    /// A file path.
    File(&'a Path),
    /// An environment variable name.
    Env(&'a str),
}

/// Resolve the one configured source of a secret.
pub(crate) fn one_source<'a>(
    key_id: &KeyId,
    file: Option<&'a Path>,
    env: Option<&'a str>,
) -> Result<Option<SecretSource<'a>>, SealingConfigError> {
    match (file, env) {
        (Some(_), Some(_)) => Err(SealingConfigError::KeySourceConflict {
            key_id: key_id.clone(),
        }),
        (Some(path), None) => Ok(Some(SecretSource::File(path))),
        (None, Some(var)) => Ok(Some(SecretSource::Env(var))),
        (None, None) => Ok(None),
    }
}

/// Read a secret from its source, warning when a key file is readable by others.
pub(crate) fn read_secret(
    key_id: &KeyId,
    source: SecretSource<'_>,
    env: EnvLookup<'_>,
) -> Result<SecretBuf, SealingConfigError> {
    match source {
        SecretSource::File(path) => {
            let bytes = SecretBuf::new(std::fs::read(path).map_err(|source| {
                SealingConfigError::KeyFileRead {
                    key_id: key_id.clone(),
                    path: path.to_path_buf(),
                    source,
                }
            })?);
            warn_if_shared(key_id, path);
            Ok(bytes)
        }
        SecretSource::Env(var) => env(var)
            .map(|value| SecretBuf::new(value.into_encoded_bytes()))
            .ok_or_else(|| SealingConfigError::KeyEnvMissing {
                key_id: key_id.clone(),
                var: var.to_owned(),
            }),
    }
}

/// Load and validate a symmetric key.
pub(crate) fn load_symmetric_key(
    key_id: &KeyId,
    source: SecretSource<'_>,
    env: EnvLookup<'_>,
) -> Result<SymmetricKey, SealingConfigError> {
    let raw = read_secret(key_id, source, env)?;
    decode_symmetric_key(key_id, raw.as_slice())
}

/// Decode a 256-bit key given as 32 raw bytes, 64 hex characters, or base64, the text
/// forms with optional surrounding whitespace.
pub(crate) fn decode_symmetric_key(
    key_id: &KeyId,
    input: &[u8],
) -> Result<SymmetricKey, SealingConfigError> {
    let encoding = || SealingConfigError::KeyEncoding {
        key_id: key_id.clone(),
    };
    if input.len() == KEY_LEN
        && !input
            .iter()
            .all(|b| b.is_ascii_graphic() || b.is_ascii_whitespace())
    {
        return Ok(SymmetricKey(SecretBuf::new(input.to_vec())));
    }
    if input.len() > MAX_KEY_TEXT_LEN {
        return Err(encoding());
    }
    let text = std::str::from_utf8(input).map_err(|_| encoding())?.trim();
    let decoded = match decode_hex(text) {
        Some(bytes) => bytes,
        None => SecretBuf::new(openssl::base64::decode_block(text).map_err(|_| encoding())?),
    };
    if decoded.as_slice().len() != KEY_LEN {
        return Err(SealingConfigError::KeyLength {
            key_id: key_id.clone(),
            len: decoded.as_slice().len(),
        });
    }
    Ok(SymmetricKey(decoded))
}

fn decode_hex(text: &str) -> Option<SecretBuf> {
    if text.len() != 2 * KEY_LEN {
        return None;
    }
    let mut out = SecretBuf::zeroed(KEY_LEN);
    for (byte, pair) in out
        .as_mut_slice()
        .iter_mut()
        .zip(text.as_bytes().as_chunks::<2>().0)
    {
        let [high, low] = pair;
        *byte = (hex_value(*high)? << 4) | hex_value(*low)?;
    }
    Some(out)
}

fn hex_value(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

fn warn_if_shared(key_id: &KeyId, path: &Path) {
    if let Some(mode) = group_or_other_mode(path) {
        tracing::warn!(
            key_id = %key_id,
            path = %path.display(),
            mode = format_args!("{mode:o}"),
            "sealing key file is accessible by group or others; restrict it to the owner (chmod 600)"
        );
    }
}

/// The permission bits of `path` when it grants any access to group or others.
#[cfg(unix)]
pub(crate) fn group_or_other_mode(path: &Path) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    let mode = std::fs::metadata(path).ok()?.permissions().mode() & 0o777;
    (mode & 0o077 != 0).then_some(mode)
}

/// The permission bits of `path` when it grants any access to group or others.
#[cfg(not(unix))]
pub(crate) fn group_or_other_mode(_path: &Path) -> Option<u32> {
    None
}

#[cfg(test)]
mod tests {
    use crate::sealing::keys::{SecretBuf, decode_symmetric_key};
    use crate::sealing::{KeyId, SealingConfigError};

    const KEY_HEX: &str = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f";
    const KEY_BASE64: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    fn key_id() -> KeyId {
        KeyId::try_from("k1".to_owned()).unwrap()
    }

    fn expected() -> Vec<u8> {
        (0u8..32).collect()
    }

    #[test]
    fn decode_symmetric_key_accepts_each_encoding() {
        let cases: [(&str, Vec<u8>); 7] = [
            ("raw bytes", expected()),
            ("hex", KEY_HEX.as_bytes().to_vec()),
            ("uppercase hex", KEY_HEX.to_uppercase().into_bytes()),
            (
                "hex with surrounding whitespace",
                format!("  {KEY_HEX}\n").into_bytes(),
            ),
            ("base64", KEY_BASE64.as_bytes().to_vec()),
            (
                "base64 with trailing newline",
                format!("{KEY_BASE64}\n").into_bytes(),
            ),
            (
                "base64 with surrounding whitespace",
                format!("\t{KEY_BASE64} \r\n").into_bytes(),
            ),
        ];
        for (name, input) in cases {
            let key =
                decode_symmetric_key(&key_id(), &input).unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(key.as_slice(), expected().as_slice(), "{name}");
        }
    }

    #[test]
    fn decode_symmetric_key_rejects_bad_input() {
        let printable_32: Vec<u8> = b"correct-horse-battery-staple-123".to_vec();
        assert_eq!(printable_32.len(), 32);
        let cases: [(&str, Vec<u8>, Option<usize>); 9] = [
            ("empty", Vec::new(), Some(0)),
            ("31 raw bytes", vec![0xff; 31], None),
            ("33 raw bytes", vec![0xff; 33], None),
            ("32 printable characters", printable_32, None),
            ("63 hex characters", KEY_HEX.as_bytes()[..63].to_vec(), None),
            (
                "hex with interior space",
                format!("{} {}", &KEY_HEX[..32], &KEY_HEX[32..]).into_bytes(),
                None,
            ),
            (
                "base64 of 16 bytes",
                b"AAECAwQFBgcICQoLDA0ODw==".to_vec(),
                Some(16),
            ),
            ("base64 of 48 bytes", "Q".repeat(64).into_bytes(), Some(48)),
            ("oversized text", vec![b'A'; 8192], None),
        ];
        for (name, input, decoded_len) in cases {
            let err = decode_symmetric_key(&key_id(), &input).expect_err(name);
            match (decoded_len, err) {
                (Some(expected), SealingConfigError::KeyLength { key_id, len }) => {
                    assert_eq!(len, expected, "{name}");
                    assert_eq!(key_id.as_str(), "k1");
                }
                (None, SealingConfigError::KeyEncoding { key_id }) => {
                    assert_eq!(key_id.as_str(), "k1")
                }
                (_, other) => panic!("{name}: unexpected {other:?}"),
            }
        }
    }

    #[test]
    fn decode_errors_and_debug_never_contain_key_bytes() {
        let marker_hex = "4d41524b45524d41524b45524d41524b45524d41524b45524d41524b45524d41";
        let key = decode_symmetric_key(&key_id(), marker_hex.as_bytes()).unwrap();
        let debug = format!("{key:?}");
        assert!(!debug.contains("MARKER"), "{debug}");
        assert!(!debug.contains("4d41"), "{debug}");
        assert!(!debug.contains("77, 65"), "{debug}");

        let short = &marker_hex[..62];
        let err = decode_symmetric_key(&key_id(), short.as_bytes()).unwrap_err();
        for rendered in [format!("{err}"), format!("{err:?}")] {
            assert!(!rendered.contains("4d41"), "{rendered}");
        }
        assert_eq!(
            format!("{:?}", SecretBuf::new(b"MARKER".to_vec())),
            "SecretBuf(<redacted>)"
        );
    }

    #[cfg(unix)]
    #[test]
    fn group_or_other_mode_flags_shared_files() {
        use std::os::unix::fs::PermissionsExt;
        let mut name = [0u8; 8];
        openssl::rand::rand_bytes(&mut name).unwrap();
        let path = std::env::temp_dir().join(format!(
            "sealing-perm-{}",
            name.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        std::fs::write(&path, b"x").unwrap();
        for (mode, flagged) in [
            (0o600, false),
            (0o400, false),
            (0o640, true),
            (0o604, true),
            (0o644, true),
        ] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            assert_eq!(
                crate::sealing::keys::group_or_other_mode(&path),
                flagged.then_some(mode),
                "{mode:o}"
            );
        }
        std::fs::remove_file(&path).unwrap();
    }
}
