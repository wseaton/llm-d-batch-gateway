//! Request headers captured when a batch is created and forwarded on every
//! request dispatched for it, and their sealed storage encoding.

use std::collections::BTreeMap;

use crate::{batches::model::BatchId, secret::Secret};

/// Domain prefix of the additional authenticated data of sealed headers.
const AAD_DOMAIN: &[u8] = b"batch-gateway/pass-through-headers/v1";

/// Captured header values keyed by lowercase header name. Values are
/// [`Secret`]s, so they never appear in `Debug` output or logs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PassThroughHeaders(BTreeMap<String, Secret>);

impl PassThroughHeaders {
    /// Record `value` under `name`, lowercased, replacing an earlier value.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidHeader::Name`] for a name that is empty or not an
    /// RFC 9110 token, or [`InvalidHeader::Value`] for a value containing a
    /// control character other than horizontal tab.
    pub fn insert(&mut self, name: &str, value: impl Into<String>) -> Result<(), InvalidHeader> {
        if name.is_empty() || !name.chars().all(is_token_char) {
            return Err(InvalidHeader::Name);
        }
        let name = name.to_ascii_lowercase();
        let value = value.into();
        if value.chars().any(|c| c.is_control() && c != '\t') {
            return Err(InvalidHeader::Value { name });
        }
        self.0.insert(name, Secret::new(value));
        Ok(())
    }

    /// The headers ordered by name.
    pub fn iter(&self) -> impl Iterator<Item = (&str, &Secret)> {
        self.0.iter().map(|(name, value)| (name.as_str(), value))
    }

    /// Number of captured headers.
    #[must_use]
    pub fn len(&self) -> usize {
        self.0.len()
    }

    /// Whether no header was captured.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// The storage encoding sealed at rest: a JSON object of lowercase
    /// header name to value, names in ascending order.
    ///
    /// # Errors
    ///
    /// Returns [`serde_json::Error`] if serialization fails.
    pub fn encode(&self) -> Result<Vec<u8>, serde_json::Error> {
        let plain: BTreeMap<&str, &str> = self
            .0
            .iter()
            .map(|(name, value)| (name.as_str(), value.expose()))
            .collect();
        serde_json::to_vec(&plain)
    }

    /// Decode [`Self::encode`] output, validating every header again.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidHeader::Encoding`] for bytes that are not a JSON
    /// object of strings, or another [`InvalidHeader`] for a header that
    /// would be rejected by [`Self::insert`].
    pub fn decode(encoded: &[u8]) -> Result<Self, InvalidHeader> {
        let plain: BTreeMap<String, String> =
            serde_json::from_slice(encoded).map_err(|_malformed| InvalidHeader::Encoding)?;
        let mut headers = Self::default();
        for (name, value) in plain {
            headers.insert(&name, value)?;
        }
        Ok(headers)
    }
}

/// The additional authenticated data that binds sealed pass-through headers
/// to their tenant and batch, so ciphertext copied to another batch or
/// tenant does not open.
#[must_use]
pub fn sealing_aad(tenant_id: &str, batch: &BatchId) -> Vec<u8> {
    let mut aad = Vec::with_capacity(AAD_DOMAIN.len() + tenant_id.len() + 48);
    aad.extend_from_slice(AAD_DOMAIN);
    aad.push(0);
    aad.extend_from_slice(
        &u64::try_from(tenant_id.len())
            .unwrap_or(u64::MAX)
            .to_be_bytes(),
    );
    aad.extend_from_slice(tenant_id.as_bytes());
    aad.push(0);
    aad.extend_from_slice(batch.as_str().as_bytes());
    aad
}

/// Whether `c` is an RFC 9110 `tchar`.
fn is_token_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "!#$%&'*+-.^_`|~".contains(c)
}

/// A header cannot be captured.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum InvalidHeader {
    /// The name is empty or not an RFC 9110 token.
    #[error("invalid header name")]
    Name,
    /// The value contains a control character.
    #[error("invalid value for header `{name}`")]
    Value {
        /// Lowercased name of the header.
        name: String,
    },
    /// Stored headers are not a JSON object of strings.
    #[error("malformed stored headers")]
    Encoding,
}

#[cfg(test)]
mod tests {
    use crate::batches::{
        headers::{InvalidHeader, PassThroughHeaders, sealing_aad},
        model::BatchId,
    };

    #[test]
    fn encoding_round_trips_and_validates() {
        let mut headers = PassThroughHeaders::default();
        headers.insert("X-Api-Key", "hunter2").unwrap();
        headers.insert("authorization", "Bearer \u{e9}").unwrap();
        let encoded = headers.encode().unwrap();
        assert_eq!(
            encoded,
            r#"{"authorization":"Bearer \u{e9}","x-api-key":"hunter2"}"#
                .replace("\\u{e9}", "\u{e9}")
                .as_bytes()
        );
        assert_eq!(PassThroughHeaders::decode(&encoded).unwrap(), headers);
        assert_eq!(
            PassThroughHeaders::decode(b"{}").unwrap(),
            PassThroughHeaders::default()
        );
        for bad in [&b"[]"[..], b"{\"a\":1}", b"not json", b""] {
            assert_eq!(
                PassThroughHeaders::decode(bad),
                Err(InvalidHeader::Encoding)
            );
        }
        assert_eq!(
            PassThroughHeaders::decode(br#"{"bad name":"v"}"#),
            Err(InvalidHeader::Name)
        );
    }

    #[test]
    fn aad_binds_tenant_and_batch() {
        let one: BatchId = "batch_00000000000000000000000000000001".parse().unwrap();
        let two: BatchId = "batch_00000000000000000000000000000002".parse().unwrap();
        let aad = sealing_aad("t1", &one);
        assert!(aad.starts_with(b"batch-gateway/pass-through-headers/v1\0"));
        assert!(aad.ends_with(one.as_str().as_bytes()));
        assert_eq!(aad, sealing_aad("t1", &one));
        assert_ne!(aad, sealing_aad("t1", &two));
        assert_ne!(aad, sealing_aad("t2", &one));
        assert_ne!(sealing_aad("a\0b", &one), sealing_aad("a", &one));
    }

    #[test]
    fn names_are_lowercased_and_later_values_replace_earlier_ones() {
        let mut headers = PassThroughHeaders::default();
        assert!(headers.is_empty());
        headers.insert("X-Api-Key", "first").unwrap();
        headers.insert("x-api-key", "second").unwrap();
        headers.insert("Authorization", "Bearer\ttoken ").unwrap();
        headers.insert("x-empty", "").unwrap();
        assert_eq!(headers.len(), 3);
        let pairs: Vec<(&str, &str)> = headers
            .iter()
            .map(|(name, value)| (name, value.expose()))
            .collect();
        assert_eq!(
            pairs,
            [
                ("authorization", "Bearer\ttoken "),
                ("x-api-key", "second"),
                ("x-empty", "")
            ]
        );
    }

    #[test]
    fn debug_never_shows_values() {
        let mut headers = PassThroughHeaders::default();
        headers.insert("x-api-key", "hunter2").unwrap();
        let debug = format!("{headers:?}");
        assert!(!debug.contains("hunter2"), "{debug}");
        assert!(debug.contains("x-api-key"), "{debug}");
    }

    #[test]
    fn invalid_names_and_values_are_rejected() {
        let mut headers = PassThroughHeaders::default();
        for name in ["", "x api", "x:y", "x\ny", "\u{e9}", "x/y", "(x)"] {
            assert_eq!(
                headers.insert(name, "v"),
                Err(InvalidHeader::Name),
                "{name:?}"
            );
        }
        headers.insert("!#$%&'*+-.^_`|~09azAZ", "v").unwrap();
        for value in ["a\r\nb", "a\nb", "a\u{0}b", "a\u{7f}b", "\u{85}"] {
            assert_eq!(
                headers.insert("X-Key", value),
                Err(InvalidHeader::Value {
                    name: "x-key".to_owned()
                }),
                "{value:?}"
            );
        }
        assert_eq!(headers.len(), 1);
    }
}
