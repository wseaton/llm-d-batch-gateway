//! JSON pointers (RFC 6901) and pointer patterns with `*` and trailing `**` wildcards.

use std::fmt;

use serde::{Deserialize, Serialize};

/// Errors raised while parsing a pointer pattern.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PointerError {
    /// A non-empty pointer did not start with `/`.
    #[error("JSON pointer {0:?} must be empty or start with '/'")]
    MissingLeadingSlash(String),
    /// A `**` segment was not the last segment of a pattern.
    #[error("'**' must be the last segment of pattern {0:?}")]
    RestNotLast(String),
}

/// Escapes one reference token for use in a JSON pointer.
pub fn escape_token(token: &str) -> String {
    token.replace('~', "~0").replace('/', "~1")
}

/// Renders reference tokens as a JSON pointer.
pub fn render(tokens: &[String]) -> String {
    tokens
        .iter()
        .map(|token| format!("/{}", escape_token(token)))
        .collect()
}

/// Splits a JSON pointer into unescaped reference tokens.
///
/// # Errors
///
/// Returns [`PointerError::MissingLeadingSlash`] for a non-empty pointer without a leading `/`.
pub fn split(pointer: &str) -> Result<Vec<String>, PointerError> {
    if pointer.is_empty() {
        return Ok(Vec::new());
    }
    let Some(rest) = pointer.strip_prefix('/') else {
        return Err(PointerError::MissingLeadingSlash(pointer.to_owned()));
    };
    Ok(rest
        .split('/')
        .map(|token| token.replace("~1", "/").replace("~0", "~"))
        .collect())
}

/// One segment of a [`PointerPattern`].
#[derive(Debug, Clone, PartialEq, Eq)]
enum Segment {
    Any,
    Rest,
    Token(String),
}

/// A JSON pointer in which a `*` segment matches any single reference token and a final `**`
/// segment matches any number of remaining tokens, including none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PointerPattern {
    raw: String,
    segments: Vec<Segment>,
}

impl PointerPattern {
    /// Parses a pointer pattern.
    ///
    /// # Errors
    ///
    /// Returns [`PointerError`] for a non-empty pattern without a leading `/` or a `**` that is
    /// not the last segment.
    pub fn parse(raw: &str) -> Result<Self, PointerError> {
        let tokens = split(raw)?;
        let last = tokens.len().saturating_sub(1);
        let mut segments = Vec::with_capacity(tokens.len());
        for (index, token) in tokens.into_iter().enumerate() {
            segments.push(match token.as_str() {
                "*" => Segment::Any,
                "**" if index == last => Segment::Rest,
                "**" => return Err(PointerError::RestNotLast(raw.to_owned())),
                _ => Segment::Token(token),
            });
        }
        Ok(Self {
            raw: raw.to_owned(),
            segments,
        })
    }

    /// Reports whether the pattern matches the pointer made of `tokens`.
    pub fn matches(&self, tokens: &[String]) -> bool {
        let (fixed, open_ended) = match self.segments.split_last() {
            Some((Segment::Rest, fixed)) => (fixed, true),
            _ => (self.segments.as_slice(), false),
        };
        let length_ok = if open_ended {
            tokens.len() >= fixed.len()
        } else {
            tokens.len() == fixed.len()
        };
        length_ok
            && fixed
                .iter()
                .zip(tokens)
                .all(|(segment, token)| match segment {
                    Segment::Any | Segment::Rest => true,
                    Segment::Token(expected) => expected == token,
                })
    }
}

impl TryFrom<String> for PointerPattern {
    type Error = PointerError;

    fn try_from(raw: String) -> Result<Self, Self::Error> {
        Self::parse(&raw)
    }
}

impl From<PointerPattern> for String {
    fn from(pattern: PointerPattern) -> Self {
        pattern.raw
    }
}

impl fmt::Display for PointerPattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.raw)
    }
}

#[cfg(test)]
mod tests {
    use crate::pointer::{PointerError, PointerPattern, render, split};

    fn tokens(raw: &[&str]) -> Vec<String> {
        raw.iter().map(|token| (*token).to_owned()).collect()
    }

    #[test]
    fn render_and_split_round_trip_escaped_tokens() {
        let original = tokens(&["body", "a/b", "c~d", ""]);
        let rendered = render(&original);
        assert_eq!(rendered, "/body/a~1b/c~0d/");
        assert_eq!(split(&rendered).unwrap(), original);
    }

    #[test]
    fn split_root_is_empty() {
        assert!(split("").unwrap().is_empty());
    }

    #[test]
    fn split_rejects_missing_slash() {
        assert_eq!(
            split("body"),
            Err(PointerError::MissingLeadingSlash("body".to_owned()))
        );
    }

    #[test]
    fn pattern_matching() {
        let cases = [
            ("exact", "/body/first_id", vec!["body", "first_id"], true),
            ("wildcard", "/body/*/id", vec!["body", "x", "id"], true),
            ("too short", "/body/*/id", vec!["body", "x"], false),
            ("too long", "/body", vec!["body", "x"], false),
            ("token differs", "/status", vec!["body"], false),
            ("root", "", vec![], true),
            (
                "rest matches subtree",
                "/body/**",
                vec!["body", "a", "b"],
                true,
            ),
            (
                "rest matches the node itself",
                "/body/**",
                vec!["body"],
                true,
            ),
            ("rest needs its prefix", "/body/**", vec!["status"], false),
            ("rest after wildcard", "/*/**", vec!["headers", "x"], true),
        ];
        for (name, pattern, path, expected) in cases {
            let pattern = PointerPattern::parse(pattern).unwrap();
            assert_eq!(pattern.matches(&tokens(&path)), expected, "{name}");
        }
    }

    #[test]
    fn pattern_serde_round_trip() {
        let pattern: PointerPattern = serde_json::from_str("\"/headers/*\"").unwrap();
        assert!(pattern.matches(&tokens(&["headers", "content-type"])));
        assert_eq!(serde_json::to_string(&pattern).unwrap(), "\"/headers/*\"");
        assert!(serde_json::from_str::<PointerPattern>("\"headers\"").is_err());
    }

    #[test]
    fn rest_must_be_last() {
        assert_eq!(
            PointerPattern::parse("/**/id"),
            Err(PointerError::RestNotLast("/**/id".to_owned()))
        );
    }
}
