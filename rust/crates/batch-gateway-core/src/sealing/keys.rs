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

/// Decode a 256-bit key given as 64 hex characters or standard base64 of 32 bytes, with
/// optional surrounding whitespace. A key whose bytes are all equal is refused.
pub(crate) fn decode_symmetric_key(
    key_id: &KeyId,
    input: &[u8],
) -> Result<SymmetricKey, SealingConfigError> {
    let encoding = || SealingConfigError::KeyEncoding {
        key_id: key_id.clone(),
    };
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
    if let Some((first, rest)) = decoded.as_slice().split_first()
        && rest.iter().all(|b| b == first)
    {
        return Err(SealingConfigError::KeyWeak {
            key_id: key_id.clone(),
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
    if let Some(mode) = group_or_other_mode(path, process_gids().as_deref()) {
        tracing::warn!(
            key_id = %key_id,
            path = %path.display(),
            mode = format_args!("{mode:o}"),
            "sealing key file is accessible by others or by a group this process is not in; restrict it to the owner (chmod 600) or to a group of this process"
        );
    }
}

/// The permission bits of `path` when they share it too widely: any bit for
/// others always, any group bit when the file's group is not among
/// `process_gids`. When `process_gids` is unknown, group read alone is
/// accepted and only group write or execute is reported, so a key mounted
/// `0440` with a supplementary group, as a Kubernetes Secret volume with
/// `fsGroup` is, does not warn.
#[cfg(unix)]
pub(crate) fn group_or_other_mode(path: &Path, process_gids: Option<&[u32]>) -> Option<u32> {
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    let metadata = std::fs::metadata(path).ok()?;
    let mode = metadata.permissions().mode() & 0o777;
    let group_bits = match process_gids {
        Some(gids) if gids.contains(&metadata.gid()) => 0,
        Some(_) => mode & 0o070,
        None => mode & 0o030,
    };
    (mode & 0o007 != 0 || group_bits != 0).then_some(mode)
}

/// The permission bits of `path` when they share it too widely.
#[cfg(not(unix))]
pub(crate) fn group_or_other_mode(_path: &Path, _process_gids: Option<&[u32]>) -> Option<u32> {
    None
}

/// The real, effective, saved, filesystem and supplementary group ids of
/// this process, read from `/proc/self/status`; `None` where that file does
/// not exist, as outside Linux.
fn process_gids() -> Option<Vec<u32>> {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .map(|status| gids_from_status(&status))
}

/// The ids on the `Gid:` and `Groups:` lines of a `/proc/<pid>/status` text.
fn gids_from_status(status: &str) -> Vec<u32> {
    status
        .lines()
        .filter_map(|line| {
            line.strip_prefix("Gid:")
                .or_else(|| line.strip_prefix("Groups:"))
        })
        .flat_map(str::split_whitespace)
        .filter_map(|id| id.parse().ok())
        .collect()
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
        let cases: [(&str, Vec<u8>); 6] = [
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
        let cases: [(&str, Vec<u8>, Option<usize>); 12] = [
            ("empty", Vec::new(), Some(0)),
            ("31 raw bytes", vec![0xff; 31], None),
            ("32 raw bytes", expected(), None),
            ("32 raw high bytes", (0x80u8..0xa0).collect(), None),
            (
                "32 raw tab-led bytes",
                [vec![b'\t'], (1u8..32).collect()].concat(),
                None,
            ),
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
    fn decode_symmetric_key_refuses_keys_of_one_repeated_byte() {
        let base64_zeros = openssl::base64::encode_block(&[0u8; 32]);
        for (name, input) in [
            ("hex zeros", "00".repeat(32)),
            ("hex 0xab", "ab".repeat(32)),
            ("uppercase hex 0xff", "FF".repeat(32)),
            ("base64 zeros", base64_zeros),
        ] {
            let err = decode_symmetric_key(&key_id(), input.as_bytes()).expect_err(name);
            assert!(
                matches!(&err, SealingConfigError::KeyWeak { key_id } if key_id.as_str() == "k1"),
                "{name}: {err:?}"
            );
        }
        let mut almost = "ab".repeat(32);
        almost.replace_range(62.., "ac");
        decode_symmetric_key(&key_id(), almost.as_bytes()).unwrap();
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
        use std::os::unix::fs::{MetadataExt, PermissionsExt};
        let mut name = [0u8; 8];
        openssl::rand::rand_bytes(&mut name).unwrap();
        let path = std::env::temp_dir().join(format!(
            "sealing-perm-{}",
            name.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        std::fs::write(&path, b"x").unwrap();
        let gid = std::fs::metadata(&path).unwrap().gid();
        let member = [gid.wrapping_add(1), gid];
        let stranger = [gid.wrapping_add(1)];
        for (mode, in_group, not_in_group, unknown) in [
            (0o600, false, false, false),
            (0o400, false, false, false),
            (0o440, false, true, false),
            (0o640, false, true, false),
            (0o460, false, true, true),
            (0o660, false, true, true),
            (0o610, false, true, true),
            (0o604, true, true, true),
            (0o401, true, true, true),
            (0o644, true, true, true),
        ] {
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(mode)).unwrap();
            for (gids, flagged) in [
                (Some(member.as_slice()), in_group),
                (Some(stranger.as_slice()), not_in_group),
                (None, unknown),
            ] {
                assert_eq!(
                    crate::sealing::keys::group_or_other_mode(&path, gids),
                    flagged.then_some(mode),
                    "{mode:o} {gids:?}"
                );
            }
        }
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o440)).unwrap();
        let own = crate::sealing::keys::process_gids();
        if cfg!(target_os = "linux") {
            let gids = own.as_deref().unwrap();
            assert!(gids.contains(&gid), "{gids:?} lacks {gid}");
        } else {
            assert_eq!(own, None);
        }
        assert_eq!(
            crate::sealing::keys::group_or_other_mode(&path, own.as_deref()),
            None,
            "0440 in this process's own group"
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn gids_are_read_from_the_status_text() {
        let status = "Name:\tbatch-gateway\nUid:\t1000\t1000\t1000\t1000\nGid:\t1000\t1001\t1000\t1000\nFDSize:\t64\nGroups:\t4 24 2000 \nNgid:\t0\n";
        assert_eq!(
            crate::sealing::keys::gids_from_status(status),
            [1000, 1001, 1000, 1000, 4, 24, 2000]
        );
        assert_eq!(
            crate::sealing::keys::gids_from_status("Gid:\t0\t0\t0\t0\nGroups:\n"),
            [0, 0, 0, 0]
        );
        assert!(crate::sealing::keys::gids_from_status("").is_empty());
    }
}
