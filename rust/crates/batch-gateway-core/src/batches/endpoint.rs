//! Inference endpoints a batch may target.

use std::{collections::BTreeSet, fmt, str::FromStr};

use serde::{Deserialize, Serialize};

/// The endpoints of the pinned OpenAI `CreateBatchRequest.endpoint` enum.
pub const OPENAI_ENDPOINTS: [&str; 8] = [
    "/v1/responses",
    "/v1/chat/completions",
    "/v1/embeddings",
    "/v1/completions",
    "/v1/moderations",
    "/v1/images/generations",
    "/v1/images/edits",
    "/v1/videos",
];

/// A canonical absolute URL path: one or more nonempty segments, none of them
/// `.` or `..`, made of RFC 3986 path characters without percent escapes.
#[derive(Clone, Debug, Deserialize, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct Endpoint(String);

impl Endpoint {
    /// The path as written on the wire.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Endpoint {
    /// Validate `value` as a canonical endpoint path.
    fn validate(value: &str) -> Result<(), EndpointError> {
        let Some(path) = value.strip_prefix('/') else {
            return Err(EndpointError::NotAbsolute);
        };
        if let Some(c) = path.chars().find(|&c| c != '/' && !is_path_char(c)) {
            return Err(EndpointError::InvalidCharacter(c));
        }
        if path
            .split('/')
            .any(|segment| segment.is_empty() || segment == "." || segment == "..")
        {
            return Err(EndpointError::NotCanonical);
        }
        Ok(())
    }
}

impl FromStr for Endpoint {
    type Err = EndpointError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        Self::validate(value)?;
        Ok(Self(value.to_owned()))
    }
}

impl TryFrom<String> for Endpoint {
    type Error = EndpointError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::validate(&value)?;
        Ok(Self(value))
    }
}

impl From<Endpoint> for String {
    fn from(endpoint: Endpoint) -> Self {
        endpoint.0
    }
}

impl fmt::Display for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `c` is an RFC 3986 `pchar` other than `%`.
fn is_path_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || "-._~!$&'()*+,;=:@".contains(c)
}

/// An endpoint path is malformed or not accepted.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum EndpointError {
    /// The path does not start with `/`.
    #[error("endpoint must be an absolute path")]
    NotAbsolute,
    /// The path contains a character outside the unescaped path set,
    /// including `%`, `?`, `#` and whitespace.
    #[error("endpoint contains the character {0:?}")]
    InvalidCharacter(char),
    /// The path has an empty, `.` or `..` segment, or a trailing slash.
    #[error("endpoint must be a canonical path without empty, `.` or `..` segments")]
    NotCanonical,
    /// The path is well formed but neither an OpenAI endpoint nor a
    /// configured extra endpoint.
    #[error("unsupported endpoint `{0}`")]
    Unsupported(String),
}

/// The endpoints batches may target: every [`OPENAI_ENDPOINTS`] entry plus
/// operator-configured extras.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct EndpointAllowlist {
    /// Configured endpoints that are not OpenAI endpoints.
    extra: BTreeSet<Endpoint>,
}

impl EndpointAllowlist {
    /// Accept the OpenAI endpoints and `extra`. Extras that repeat an OpenAI
    /// endpoint are ignored.
    ///
    /// # Errors
    ///
    /// Returns [`EndpointError`] for the first malformed extra path.
    pub fn new<I, S>(extra: I) -> Result<Self, EndpointError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut allowlist = Self::default();
        for path in extra {
            let endpoint: Endpoint = path.as_ref().parse()?;
            if !OPENAI_ENDPOINTS.contains(&endpoint.as_str()) {
                allowlist.extra.insert(endpoint);
            }
        }
        Ok(allowlist)
    }

    /// Parse a requested endpoint and check that it is accepted.
    ///
    /// # Errors
    ///
    /// Returns [`EndpointError::Unsupported`] for a path that is not accepted,
    /// whether or not it is well formed.
    pub fn parse(&self, value: &str) -> Result<Endpoint, EndpointError> {
        match value.parse::<Endpoint>() {
            Ok(endpoint) if self.allows(&endpoint) => Ok(endpoint),
            _ => Err(EndpointError::Unsupported(value.to_owned())),
        }
    }

    /// Whether batches may target `endpoint`.
    #[must_use]
    pub fn allows(&self, endpoint: &Endpoint) -> bool {
        OPENAI_ENDPOINTS.contains(&endpoint.as_str()) || self.extra.contains(endpoint)
    }
}

#[cfg(test)]
mod tests {
    use crate::batches::endpoint::{Endpoint, EndpointAllowlist, EndpointError, OPENAI_ENDPOINTS};

    #[test]
    fn well_formed_paths_parse() {
        for good in [
            "/v1/chat/completions",
            "/a",
            "/v1/classify",
            "/v1/a-b_c.d~e",
            "/v1/x:y@z!$&'()*+,;=",
        ] {
            assert_eq!(good.parse::<Endpoint>().unwrap().as_str(), good, "{good}");
        }
    }

    #[test]
    fn malformed_paths_are_rejected_with_their_reason() {
        let cases = [
            ("", EndpointError::NotAbsolute),
            ("v1/chat", EndpointError::NotAbsolute),
            ("/", EndpointError::NotCanonical),
            ("//v1", EndpointError::NotCanonical),
            ("/v1//chat", EndpointError::NotCanonical),
            ("/v1/chat/", EndpointError::NotCanonical),
            ("/v1/./chat", EndpointError::NotCanonical),
            ("/v1/../chat", EndpointError::NotCanonical),
            ("/v1/..", EndpointError::NotCanonical),
            ("/v1/chat?x=1", EndpointError::InvalidCharacter('?')),
            ("/v1/chat#x", EndpointError::InvalidCharacter('#')),
            ("/v1/%63hat", EndpointError::InvalidCharacter('%')),
            ("/v1/a b", EndpointError::InvalidCharacter(' ')),
            ("/v1/\u{e9}", EndpointError::InvalidCharacter('\u{e9}')),
            ("/v1/a\nb", EndpointError::InvalidCharacter('\n')),
        ];
        for (bad, expected) in cases {
            assert_eq!(bad.parse::<Endpoint>(), Err(expected), "{bad:?}");
        }
    }

    #[test]
    fn default_allowlist_accepts_exactly_the_openai_endpoints() {
        let allowlist = EndpointAllowlist::default();
        for endpoint in OPENAI_ENDPOINTS {
            assert_eq!(allowlist.parse(endpoint).unwrap().as_str(), endpoint);
        }
        for rejected in ["/v1/classify", "/v1/chat/completions/", "nope", ""] {
            assert_eq!(
                allowlist.parse(rejected),
                Err(EndpointError::Unsupported(rejected.to_owned())),
                "{rejected:?}"
            );
        }
    }

    #[test]
    fn extras_extend_the_allowlist_and_are_validated() {
        let allowlist =
            EndpointAllowlist::new(["/v1/classify", "/v1/pooling", "/v1/embeddings"]).unwrap();
        assert_eq!(
            allowlist,
            EndpointAllowlist::new(["/v1/pooling", "/v1/classify"]).unwrap(),
            "an extra repeating an OpenAI endpoint is ignored"
        );
        for accepted in ["/v1/classify", "/v1/pooling", "/v1/responses"] {
            assert!(allowlist.allows(&accepted.parse().unwrap()), "{accepted}");
        }
        assert!(!allowlist.allows(&"/v1/score".parse().unwrap()));
        assert_eq!(
            EndpointAllowlist::new(["/v1/ok", "/v1/classify?mode=x"]),
            Err(EndpointError::InvalidCharacter('?'))
        );
        assert_eq!(
            EndpointAllowlist::new(["v1/classify"]),
            Err(EndpointError::NotAbsolute)
        );
    }

    #[test]
    fn conversions_and_display() {
        let endpoint = Endpoint::try_from("/v1/embeddings".to_owned()).unwrap();
        assert_eq!(endpoint.to_string(), "/v1/embeddings");
        assert_eq!(String::from(endpoint), "/v1/embeddings");
        assert!(Endpoint::try_from("/v1/".to_owned()).is_err());
        assert_eq!(
            EndpointError::Unsupported("/x".to_owned()).to_string(),
            "unsupported endpoint `/x`"
        );
    }
}
