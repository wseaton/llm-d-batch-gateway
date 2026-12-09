//! Request headers captured when a batch is created and forwarded on every
//! request dispatched for it.

use std::collections::BTreeMap;

use crate::secret::Secret;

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
}

#[cfg(test)]
mod tests {
    use crate::batches::headers::{InvalidHeader, PassThroughHeaders};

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
