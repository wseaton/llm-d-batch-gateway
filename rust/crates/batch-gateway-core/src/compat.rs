//! The `compat` setting: which gateway's behaviour and defaults the options
//! a configuration leaves unset take.

use std::fmt;

use serde::Deserialize;

/// Which gateway an unset compat-dependent option follows. An option set
/// in the configuration keeps its value under either mode.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "snake_case")]
pub enum Compat {
    /// This gateway's own behaviour and defaults.
    #[default]
    Native,
    /// The Go batch gateway's behaviour and defaults where they change the
    /// work done per request or per batch.
    Go,
}

impl Compat {
    /// The mode as written in the configuration.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Go => "go",
        }
    }
}

impl fmt::Display for Compat {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use crate::compat::Compat;

    #[test]
    fn modes_parse_from_their_names_and_native_is_the_default() {
        assert_eq!(Compat::default(), Compat::Native);
        for mode in [Compat::Native, Compat::Go] {
            let parsed: Compat = serde_json::from_value(mode.as_str().into()).unwrap();
            assert_eq!(parsed, mode);
            assert_eq!(mode.to_string(), mode.as_str());
        }
        for bad in ["Go", "GO", "rust", ""] {
            assert!(
                serde_json::from_value::<Compat>(bad.into()).is_err(),
                "{bad}"
            );
        }
    }
}
