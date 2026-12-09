//! Client key-value metadata attached to a batch.

use std::collections::BTreeMap;

/// Most key-value pairs one object may carry.
pub const MAX_METADATA_PAIRS: usize = 16;

/// Most characters in one metadata key.
pub const MAX_METADATA_KEY_CHARS: usize = 64;

/// Most characters in one metadata value.
pub const MAX_METADATA_VALUE_CHARS: usize = 512;

/// At most 16 pairs, keys of at most 64 and values of at most 512 Unicode
/// scalar values without control characters, ordered by key.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Metadata(BTreeMap<String, String>);

impl Metadata {
    /// The pairs, ordered by key.
    #[must_use]
    pub const fn as_map(&self) -> &BTreeMap<String, String> {
        &self.0
    }

    /// The pairs, ordered by key.
    #[must_use]
    pub fn into_map(self) -> BTreeMap<String, String> {
        self.0
    }
}

impl TryFrom<BTreeMap<String, String>> for Metadata {
    type Error = MetadataError;

    /// Check the pair count first, then each pair in key order, key before
    /// value, and report the first violation.
    fn try_from(pairs: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        if pairs.len() > MAX_METADATA_PAIRS {
            return Err(MetadataError::TooManyPairs { count: pairs.len() });
        }
        for (key, value) in &pairs {
            if key.chars().any(char::is_control) {
                return Err(MetadataError::ControlCharacterInKey);
            }
            if key.chars().count() > MAX_METADATA_KEY_CHARS {
                return Err(MetadataError::KeyTooLong { key: key.clone() });
            }
            if value.chars().any(char::is_control) {
                return Err(MetadataError::ControlCharacterInValue { key: key.clone() });
            }
            if value.chars().count() > MAX_METADATA_VALUE_CHARS {
                return Err(MetadataError::ValueTooLong { key: key.clone() });
            }
        }
        Ok(Self(pairs))
    }
}

/// Metadata exceeds a limit.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum MetadataError {
    /// More than [`MAX_METADATA_PAIRS`] pairs.
    #[error("at most {MAX_METADATA_PAIRS} pairs are allowed, got {count}")]
    TooManyPairs {
        /// Number of pairs supplied.
        count: usize,
    },
    /// A key longer than [`MAX_METADATA_KEY_CHARS`] characters.
    #[error("key `{key}` exceeds {MAX_METADATA_KEY_CHARS} characters")]
    KeyTooLong {
        /// The offending key.
        key: String,
    },
    /// A value longer than [`MAX_METADATA_VALUE_CHARS`] characters.
    #[error("value of key `{key}` exceeds {MAX_METADATA_VALUE_CHARS} characters")]
    ValueTooLong {
        /// Key of the offending value.
        key: String,
    },
    /// A key contains a control character such as NUL.
    #[error("keys must not contain control characters")]
    ControlCharacterInKey,
    /// A value contains a control character such as NUL.
    #[error("value of key `{key}` contains a control character")]
    ControlCharacterInValue {
        /// Key of the offending value.
        key: String,
    },
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use crate::batches::metadata::{Metadata, MetadataError};

    fn pairs(entries: &[(&str, &str)]) -> BTreeMap<String, String> {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect()
    }

    #[test]
    fn limits_are_inclusive_and_counted_in_characters() {
        let full: BTreeMap<String, String> = (0..16)
            .map(|i| (format!("k{i:02}"), "v".to_owned()))
            .collect();
        assert_eq!(Metadata::try_from(full.clone()).unwrap().as_map(), &full);
        let key = "\u{e9}".repeat(64);
        let value = "\u{1f600}".repeat(512);
        let wide = pairs(&[(&key, &value)]);
        assert_eq!(Metadata::try_from(wide.clone()).unwrap().into_map(), wide);
        assert!(
            Metadata::try_from(BTreeMap::new())
                .unwrap()
                .as_map()
                .is_empty()
        );
        assert_eq!(
            Metadata::try_from(pairs(&[("", "")]))
                .unwrap()
                .as_map()
                .len(),
            1
        );
    }

    #[test]
    fn violations_are_reported() {
        let many: BTreeMap<String, String> =
            (0..17).map(|i| (format!("k{i}"), "v".to_owned())).collect();
        assert_eq!(
            Metadata::try_from(many),
            Err(MetadataError::TooManyPairs { count: 17 })
        );
        let long_key = "k".repeat(65);
        assert_eq!(
            Metadata::try_from(pairs(&[(&long_key, "v")])),
            Err(MetadataError::KeyTooLong {
                key: long_key.clone()
            })
        );
        assert_eq!(
            Metadata::try_from(pairs(&[("k", &"v".repeat(513))])),
            Err(MetadataError::ValueTooLong {
                key: "k".to_owned()
            })
        );
        assert_eq!(
            MetadataError::TooManyPairs { count: 17 }.to_string(),
            "at most 16 pairs are allowed, got 17"
        );
    }

    #[test]
    fn the_first_violation_wins_in_a_fixed_order() {
        let long_key = "k".repeat(65);
        let long_value = "v".repeat(513);
        let mut too_many: BTreeMap<String, String> =
            (0..17).map(|i| (format!("k{i}"), "v".to_owned())).collect();
        too_many.insert(long_key.clone(), long_value.clone());
        assert_eq!(
            Metadata::try_from(too_many),
            Err(MetadataError::TooManyPairs { count: 18 })
        );
        let mixed = pairs(&[("b", &long_value), ("a", "ok"), (&long_key, "ok")]);
        assert_eq!(
            Metadata::try_from(mixed),
            Err(MetadataError::ValueTooLong {
                key: "b".to_owned()
            }),
            "pairs are checked in key order"
        );
        let both = pairs(&[(&long_key, &long_value)]);
        assert_eq!(
            Metadata::try_from(both),
            Err(MetadataError::KeyTooLong { key: long_key }),
            "the key is checked before its value"
        );
    }

    #[test]
    fn control_characters_are_rejected() {
        for key in ["a\u{0}b", "\n", "x\u{7f}", "\u{85}"] {
            assert_eq!(
                Metadata::try_from(pairs(&[(key, "v")])),
                Err(MetadataError::ControlCharacterInKey),
                "{key:?}"
            );
        }
        for value in ["\u{0}", "line\nbreak", "tab\t", "\u{9f}"] {
            assert_eq!(
                Metadata::try_from(pairs(&[("k", value)])),
                Err(MetadataError::ControlCharacterInValue {
                    key: "k".to_owned()
                }),
                "{value:?}"
            );
        }
        Metadata::try_from(pairs(&[("k", "caf\u{e9} \u{1f600}")])).unwrap();
    }
}
