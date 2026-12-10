//! Request headers captured when a batch is created and forwarded on every
//! request dispatched for it, the allowlist that selects them, and their
//! sealed storage encoding.

use std::collections::{BTreeMap, BTreeSet};

use crate::{
    batches::model::BatchId,
    sealing::{SealError, SealedBytes, Sealer, keys::SecretBuf},
    secret::Secret,
    trace_context::{BAGGAGE, TRACEPARENT, TRACESTATE},
};

/// Domain prefix of the additional authenticated data of sealed headers.
const AAD_DOMAIN: &[u8] = b"batch-gateway/pass-through-headers/v1";

/// Hop-by-hop headers (RFC 9110 section 7.6.1) and headers describing the
/// framing or target of a message. They are never captured or forwarded,
/// nor is any header named `proxy-*`.
const NEVER_FORWARDED: [&str; 9] = [
    "connection",
    "content-length",
    "content-type",
    "host",
    "keep-alive",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

/// Headers the worker sets on every dispatched request: W3C Trace Context
/// and Baggage. They can never be allowed, so a client value never reaches
/// the inference endpoint.
const RESERVED: [&str; 3] = [TRACEPARENT, TRACESTATE, BAGGAGE];

/// Prefixes of the inference gateway and endpoint picker control headers:
/// objective, fairness ID, queue TTL, SLO, model rewrite and destination
/// endpoint headers. Like [`RESERVED`], they can never be allowed.
const RESERVED_PREFIXES: [&str; 3] = ["x-llm-d-", "x-gateway-", "x-slo-"];

/// Captured header values keyed by lowercase header name. Values are
/// [`Secret`]s, so they never appear in `Debug` output or logs.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct PassThroughHeaders(BTreeMap<String, Secret>);

/// The pass-through allowlist: lowercase names of the headers captured at
/// batch creation and forwarded on dispatch. Hop-by-hop and framing headers
/// and `proxy-*` headers are never on it, even when configured. Reserved
/// headers (see [`is_reserved`]) cannot be configured.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct HeaderAllowlist(BTreeSet<String>);

impl HeaderAllowlist {
    /// Allow `names`, matched case-insensitively. A configured name that is
    /// never forwarded is left out with a warning.
    ///
    /// # Errors
    ///
    /// Returns [`AllowlistError::InvalidName`] for a name that is empty or
    /// not an RFC 9110 token, and [`AllowlistError::Reserved`] for a
    /// reserved name.
    pub fn new<S: AsRef<str>>(names: impl IntoIterator<Item = S>) -> Result<Self, AllowlistError> {
        let mut allowed = BTreeSet::new();
        for name in names {
            let name = name.as_ref();
            if name.is_empty() || !name.chars().all(is_token_char) {
                return Err(AllowlistError::InvalidName(name.to_owned()));
            }
            let name = name.to_ascii_lowercase();
            if is_reserved(&name) {
                return Err(AllowlistError::Reserved(name));
            }
            if never_forwarded(&name) {
                tracing::warn!(
                    header = %name,
                    "configured pass-through header is hop-by-hop or framing and is never forwarded"
                );
                continue;
            }
            allowed.insert(name);
        }
        Ok(Self(allowed))
    }

    /// Whether `name` is allowed, ignoring ASCII case.
    #[must_use]
    pub fn allows(&self, name: &str) -> bool {
        self.0
            .iter()
            .any(|allowed| allowed.eq_ignore_ascii_case(name))
    }

    /// Remove every header of `headers` that is not allowed and return the
    /// removed names.
    pub fn retain_allowed(&self, headers: &mut PassThroughHeaders) -> Vec<String> {
        let mut dropped = Vec::new();
        headers.0.retain(|name, _value| {
            let allowed = self.0.contains(name);
            if !allowed {
                dropped.push(name.clone());
            }
            allowed
        });
        dropped
    }
}

/// Whether header `name`, in any case, is set by the worker on dispatch and
/// so can never be a pass-through header: `traceparent`, `tracestate`,
/// `baggage`, and every `x-llm-d-*`, `x-gateway-*` and `x-slo-*` header.
#[must_use]
pub fn is_reserved(name: &str) -> bool {
    RESERVED
        .iter()
        .any(|reserved| name.eq_ignore_ascii_case(reserved))
        || RESERVED_PREFIXES.iter().any(|prefix| {
            name.get(..prefix.len())
                .is_some_and(|head| head.eq_ignore_ascii_case(prefix))
        })
}

/// Whether the lowercase header `name` is never captured or forwarded.
fn never_forwarded(name: &str) -> bool {
    NEVER_FORWARDED.contains(&name) || name.starts_with("proxy-")
}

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
        struct PlainMap<'a>(&'a BTreeMap<String, Secret>);
        impl serde::Serialize for PlainMap<'_> {
            fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
                serializer.collect_map(
                    self.0
                        .iter()
                        .map(|(name, value)| (name.as_str(), value.expose())),
                )
            }
        }
        let capacity = self
            .0
            .iter()
            .map(|(name, value)| name.len() + 2 * value.expose().len() + 6)
            .sum::<usize>()
            + 2;
        let mut encoded = Vec::with_capacity(capacity);
        serde_json::to_writer(&mut encoded, &PlainMap(&self.0))?;
        Ok(encoded)
    }

    /// Seal the headers of `batch` of tenant `tenant_id` for storage, bound
    /// to their [`sealing_aad`]. The encoded plaintext is overwritten once
    /// sealed.
    ///
    /// # Errors
    ///
    /// Returns [`SealHeadersError`] when encoding or sealing fails.
    pub fn seal(
        &self,
        sealer: &dyn Sealer,
        tenant_id: &str,
        batch: &BatchId,
    ) -> Result<SealedBytes, SealHeadersError> {
        let encoded = SecretBuf::new(self.encode().map_err(SealHeadersError::Encoding)?);
        sealer
            .seal(&sealing_aad(tenant_id, batch), encoded.as_slice())
            .map_err(SealHeadersError::Sealing)
    }

    /// Open the headers [`Self::seal`] sealed for `batch` of tenant
    /// `tenant_id` and decode them. The opened plaintext is overwritten once
    /// decoded.
    ///
    /// # Errors
    ///
    /// Returns [`OpenHeadersError`] when the envelope does not open or its
    /// contents are not valid headers.
    pub fn open(
        sealer: &dyn Sealer,
        tenant_id: &str,
        batch: &BatchId,
        sealed: &SealedBytes,
    ) -> Result<Self, OpenHeadersError> {
        let plain = SecretBuf::new(
            sealer
                .open(&sealing_aad(tenant_id, batch), sealed)
                .map_err(OpenHeadersError::Sealing)?,
        );
        Self::decode(plain.as_slice()).map_err(OpenHeadersError::Decoding)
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
pub(crate) fn is_token_char(c: char) -> bool {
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

/// A configured pass-through allowlist is unusable.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum AllowlistError {
    /// A name is empty or not an RFC 9110 token.
    #[error("invalid pass-through header name `{0}`")]
    InvalidName(String),
    /// A name is reserved for trace context or inference routing headers
    /// the worker sets itself.
    #[error(
        "pass-through header `{0}` is reserved: trace context and inference routing headers are set by the worker"
    )]
    Reserved(String),
}

/// Headers could not be sealed.
#[derive(Debug, thiserror::Error)]
pub enum SealHeadersError {
    /// The headers could not be encoded.
    #[error("could not encode pass-through headers")]
    Encoding(#[source] serde_json::Error),
    /// The encoded headers could not be sealed.
    #[error("could not seal pass-through headers")]
    Sealing(#[source] SealError),
}

/// Sealed headers could not be opened.
#[derive(Debug, thiserror::Error)]
pub enum OpenHeadersError {
    /// The envelope did not open.
    #[error("could not open pass-through headers")]
    Sealing(#[source] SealError),
    /// The opened contents are not valid headers.
    #[error("opened pass-through headers are invalid")]
    Decoding(#[source] InvalidHeader),
}

impl OpenHeadersError {
    /// Whether opening again may succeed: only a crypto backend failure is
    /// transient.
    #[must_use]
    pub fn is_transient(&self) -> bool {
        matches!(self, Self::Sealing(error) if error.is_transient())
    }
}

#[cfg(test)]
mod tests {
    use crate::{
        batches::{
            headers::{
                AllowlistError, HeaderAllowlist, InvalidHeader, OpenHeadersError,
                PassThroughHeaders, is_reserved, sealing_aad,
            },
            model::BatchId,
        },
        sealing::{SealError, Sealer, SealingSettings, sealer::EnvelopeSealer},
        test_logs::Logs,
    };

    fn batch(n: u8) -> BatchId {
        format!("batch_{n:032x}").parse().unwrap()
    }

    fn symmetric_sealer() -> EnvelopeSealer {
        let mut name = [0u8; 8];
        openssl::rand::rand_bytes(&mut name).unwrap();
        let path = std::env::temp_dir().join(format!(
            "headers-key-{}",
            name.iter().map(|b| format!("{b:02x}")).collect::<String>()
        ));
        let mut key = [0u8; 32];
        openssl::rand::rand_bytes(&mut key).unwrap();
        std::fs::write(&path, openssl::base64::encode_block(&key)).unwrap();
        let settings: SealingSettings = serde_json::from_value(serde_json::json!({
            "symmetric": {"active_key": "k1", "keys": [{"id": "k1", "file": path}]}
        }))
        .unwrap();
        let sealer = settings.build().unwrap();
        std::fs::remove_file(&path).unwrap();
        sealer
    }

    fn sample() -> PassThroughHeaders {
        let mut headers = PassThroughHeaders::default();
        headers.insert("Authorization", "Bearer sk-SECRET").unwrap();
        headers.insert("x-api-key", "hunter2").unwrap();
        headers
    }

    #[test]
    fn seal_and_open_round_trip_bound_to_tenant_and_batch() {
        let disabled = SealingSettings {
            enabled: false,
            ..SealingSettings::default()
        }
        .build()
        .unwrap();
        for sealer in [symmetric_sealer(), disabled] {
            let sealed = sample().seal(&sealer, "t1", &batch(1)).unwrap();
            assert_eq!(
                PassThroughHeaders::open(&sealer, "t1", &batch(1), &sealed).unwrap(),
                sample()
            );
            let direct = sealer.open(&sealing_aad("t1", &batch(1)), &sealed).unwrap();
            assert_eq!(PassThroughHeaders::decode(&direct).unwrap(), sample());
        }
        let sealer = symmetric_sealer();
        let sealed = sample().seal(&sealer, "t1", &batch(1)).unwrap();
        assert!(
            !sealed
                .as_bytes()
                .windows(6)
                .any(|window| window == b"SECRET")
        );
        for (tenant, id) in [("t2", batch(1)), ("t1", batch(2))] {
            let error = PassThroughHeaders::open(&sealer, tenant, &id, &sealed).unwrap_err();
            assert!(
                matches!(
                    error,
                    OpenHeadersError::Sealing(SealError::AuthenticationFailed)
                ),
                "{error:?}"
            );
            assert!(!error.is_transient());
        }
    }

    #[test]
    fn opened_contents_that_are_not_headers_fail_to_decode() {
        let sealer = symmetric_sealer();
        for (contents, expected) in [
            (&b"[]"[..], InvalidHeader::Encoding),
            (br#"{"bad name":"v"}"#, InvalidHeader::Name),
            (
                br#"{"x-k":"a\nb"}"#,
                InvalidHeader::Value {
                    name: "x-k".to_owned(),
                },
            ),
        ] {
            let sealed = sealer
                .seal(&sealing_aad("t1", &batch(1)), contents)
                .unwrap();
            let error = PassThroughHeaders::open(&sealer, "t1", &batch(1), &sealed).unwrap_err();
            assert!(
                matches!(&error, OpenHeadersError::Decoding(invalid) if *invalid == expected),
                "{error:?}"
            );
            assert!(!error.is_transient());
        }
        assert!(
            OpenHeadersError::Sealing(SealError::Backend(openssl::error::ErrorStack::get()))
                .is_transient()
        );
    }

    #[test]
    fn the_allowlist_keeps_configured_headers_only() {
        let (logs, _guard) = Logs::capture();
        let allowlist = HeaderAllowlist::new([
            "Authorization",
            "X-Api-Key",
            "Host",
            "Content-Length",
            "Proxy-Authorization",
            "TE",
        ])
        .unwrap();
        let warnings = logs.lines_with("never forwarded");
        assert_eq!(warnings.len(), 4, "{}", logs.text());
        for name in ["host", "content-length", "proxy-authorization", "te"] {
            assert!(
                warnings.iter().any(|line| line.contains(name)),
                "{name}: {warnings:?}"
            );
        }
        for allowed in ["authorization", "AUTHORIZATION", "x-api-key"] {
            assert!(allowlist.allows(allowed), "{allowed}");
        }
        for refused in [
            "host",
            "content-length",
            "proxy-authorization",
            "te",
            "x-other",
            "",
        ] {
            assert!(!allowlist.allows(refused), "{refused}");
        }

        let mut forged = sample();
        for name in [
            "x-forged",
            "host",
            "connection",
            "keep-alive",
            "proxy-connection",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "content-length",
            "content-type",
        ] {
            forged.insert(name, "injected").unwrap();
        }
        let dropped = allowlist.retain_allowed(&mut forged);
        assert_eq!(forged, sample());
        assert_eq!(
            dropped,
            [
                "connection",
                "content-length",
                "content-type",
                "host",
                "keep-alive",
                "proxy-connection",
                "te",
                "trailer",
                "transfer-encoding",
                "upgrade",
                "x-forged",
            ]
        );
        assert!(
            HeaderAllowlist::default()
                .retain_allowed(&mut sample())
                .len()
                == 2
        );
    }

    #[test]
    fn allowlist_names_must_be_tokens() {
        for name in ["", "x api", "x:y", "t\u{e9}"] {
            assert_eq!(
                HeaderAllowlist::new([name]),
                Err(AllowlistError::InvalidName(name.to_owned()))
            );
        }
        assert_eq!(
            HeaderAllowlist::new(Vec::<String>::new()).unwrap(),
            HeaderAllowlist::default()
        );
    }

    #[test]
    fn reserved_names_cannot_be_allowed() {
        for name in [
            "traceparent",
            "TraceParent",
            "tracestate",
            "baggage",
            "x-llm-d-inference-objective",
            "X-LLM-D-Inference-Fairness-Id",
            "x-llm-d-inference-ttl",
            "x-llm-d-slo-ttft-ms",
            "x-llm-d-model-name-rewrite",
            "x-gateway-inference-objective",
            "x-gateway-inference-fairness-id",
            "x-gateway-destination-endpoint",
            "x-gateway-destination-endpoint-subset",
            "x-slo-ttft-ms",
        ] {
            assert!(is_reserved(name), "{name}");
            assert_eq!(
                HeaderAllowlist::new(["authorization", name]),
                Err(AllowlistError::Reserved(name.to_ascii_lowercase())),
                "{name}"
            );
        }
        for name in [
            "x-llm-d",
            "x-gateway",
            "traceparent-x",
            "x-baggage",
            "authorization",
        ] {
            assert!(!is_reserved(name), "{name}");
        }
        assert_eq!(
            AllowlistError::Reserved("baggage".to_owned()).to_string(),
            "pass-through header `baggage` is reserved: trace context and inference routing headers are set by the worker"
        );
        let mut forged = PassThroughHeaders::default();
        forged.insert("traceparent", "00-forged").unwrap();
        forged
            .insert("x-llm-d-inference-fairness-id", "forged")
            .unwrap();
        forged.insert("authorization", "Bearer x").unwrap();
        let allowlist = HeaderAllowlist::new(["Authorization"]).unwrap();
        assert_eq!(
            allowlist.retain_allowed(&mut forged),
            ["traceparent", "x-llm-d-inference-fairness-id"]
        );
        assert_eq!(forged.len(), 1);
    }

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
