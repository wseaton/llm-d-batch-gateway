//! The time frame within which a batch must finish.

use std::{fmt, str::FromStr, time::Duration};

use serde::{Deserialize, Serialize};

/// Longest accepted `completion_window` text.
pub const MAX_COMPLETION_WINDOW_LEN: usize = 32;

/// A `completion_window` such as `24h` or `1h30m`: one or more whole-number
/// components with the unit `h`, `m` or `s`, keeping the client's text.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct CompletionWindow {
    /// The text as the client sent it.
    text: String,
    /// The window in whole seconds.
    seconds: u64,
}

impl CompletionWindow {
    /// The text as the client sent it.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The window in whole seconds.
    #[must_use]
    pub const fn seconds(&self) -> u64 {
        self.seconds
    }

    /// The window as a duration.
    #[must_use]
    pub const fn duration(&self) -> Duration {
        Duration::from_secs(self.seconds)
    }
}

impl CompletionWindow {
    /// Parse and validate `text`, returning its total duration in seconds.
    fn parse_seconds(text: &str) -> Result<u64, CompletionWindowError> {
        if text.is_empty() || text.len() > MAX_COMPLETION_WINDOW_LEN {
            return Err(CompletionWindowError::Malformed);
        }
        let mut seconds = 0_u64;
        let mut rest = text;
        while !rest.is_empty() {
            let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
            let (number, tail) = rest.split_at_checked(digits).unwrap_or_default();
            let mut units = tail.chars();
            let scale = match units.next() {
                Some('h') => 3_600,
                Some('m') => 60,
                Some('s') => 1,
                _ => return Err(CompletionWindowError::Malformed),
            };
            let component = number
                .parse::<u64>()
                .ok()
                .and_then(|n| n.checked_mul(scale))
                .ok_or(CompletionWindowError::Malformed)?;
            seconds = seconds
                .checked_add(component)
                .ok_or(CompletionWindowError::Malformed)?;
            rest = units.as_str();
        }
        Ok(seconds)
    }
}

impl FromStr for CompletionWindow {
    type Err = CompletionWindowError;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        let seconds = Self::parse_seconds(text)?;
        Ok(Self {
            text: text.to_owned(),
            seconds,
        })
    }
}

impl TryFrom<String> for CompletionWindow {
    type Error = CompletionWindowError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        let seconds = Self::parse_seconds(&value)?;
        Ok(Self {
            text: value,
            seconds,
        })
    }
}

impl From<CompletionWindow> for String {
    fn from(window: CompletionWindow) -> Self {
        window.text
    }
}

impl fmt::Display for CompletionWindow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

/// A `completion_window` is malformed or out of bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CompletionWindowError {
    /// The text is not a sequence of whole-number `h`, `m` or `s` components
    /// of at most 32 characters, or it overflows.
    #[error("must be a duration such as `24h` made of whole-number h, m and s components")]
    Malformed,
    /// The window is outside the configured bounds.
    #[error("must be between {min_seconds} and {max_seconds} seconds")]
    OutOfRange {
        /// Shortest accepted window in seconds.
        min_seconds: u64,
        /// Longest accepted window in seconds.
        max_seconds: u64,
    },
}

/// Shortest and longest accepted completion windows, in whole seconds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CompletionWindowBounds {
    /// Shortest accepted window in seconds.
    min_seconds: u64,
    /// Longest accepted window in seconds.
    max_seconds: u64,
}

impl CompletionWindowBounds {
    /// Default shortest window: one second.
    pub const DEFAULT_MIN: Duration = Duration::from_secs(1);

    /// Default longest window: thirty days.
    pub const DEFAULT_MAX: Duration = Duration::from_secs(30 * 24 * 3_600);

    /// Longest window any bounds may accept: one year.
    pub const LIMIT: Duration = Duration::from_secs(366 * 24 * 3_600);

    /// Bounds from `min` to `max` inclusive. Sub-second parts are dropped.
    ///
    /// # Errors
    ///
    /// Returns [`CompletionWindowBoundsError`] when `min` is under one second
    /// or above `max`, or `max` is above [`Self::LIMIT`].
    pub fn new(min: Duration, max: Duration) -> Result<Self, CompletionWindowBoundsError> {
        let (min_seconds, max_seconds) = (min.as_secs(), max.as_secs());
        if min_seconds == 0 {
            return Err(CompletionWindowBoundsError::ZeroMinimum);
        }
        if max_seconds > Self::LIMIT.as_secs() {
            return Err(CompletionWindowBoundsError::MaximumTooLarge);
        }
        if min_seconds > max_seconds {
            return Err(CompletionWindowBoundsError::MinimumAboveMaximum);
        }
        Ok(Self {
            min_seconds,
            max_seconds,
        })
    }

    /// Parse `text` and check it against the bounds.
    ///
    /// # Errors
    ///
    /// Returns [`CompletionWindowError::Malformed`] for unparseable text, or
    /// [`CompletionWindowError::OutOfRange`] for a window outside the bounds.
    pub fn parse(&self, text: &str) -> Result<CompletionWindow, CompletionWindowError> {
        let window: CompletionWindow = text.parse()?;
        if (self.min_seconds..=self.max_seconds).contains(&window.seconds) {
            Ok(window)
        } else {
            Err(CompletionWindowError::OutOfRange {
                min_seconds: self.min_seconds,
                max_seconds: self.max_seconds,
            })
        }
    }
}

impl Default for CompletionWindowBounds {
    fn default() -> Self {
        Self {
            min_seconds: Self::DEFAULT_MIN.as_secs(),
            max_seconds: Self::DEFAULT_MAX.as_secs(),
        }
    }
}

/// Invalid completion window bounds.
#[derive(Clone, Copy, Debug, Eq, PartialEq, thiserror::Error)]
pub enum CompletionWindowBoundsError {
    /// The shortest window must be at least one second.
    #[error("the minimum completion window must be at least one second")]
    ZeroMinimum,
    /// The shortest window exceeds the longest.
    #[error("the minimum completion window exceeds the maximum")]
    MinimumAboveMaximum,
    /// The longest window exceeds [`CompletionWindowBounds::LIMIT`].
    #[error("the maximum completion window must be at most 366 days")]
    MaximumTooLarge,
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::batches::completion_window::{
        CompletionWindow, CompletionWindowBounds, CompletionWindowBoundsError,
        CompletionWindowError,
    };

    #[test]
    fn windows_parse_to_whole_seconds_and_keep_their_text() {
        for (text, seconds) in [
            ("24h", 86_400),
            ("1s", 1),
            ("90m", 5_400),
            ("1h30m", 5_400),
            ("1h30m15s", 5_415),
            ("30s1h", 3_630),
            ("0s", 0),
            ("0024h", 86_400),
            ("1h1h", 7_200),
            ("720h", 2_592_000),
        ] {
            let window: CompletionWindow = text.parse().unwrap();
            assert_eq!(window.seconds(), seconds, "{text}");
            assert_eq!(window.duration(), Duration::from_secs(seconds), "{text}");
            assert_eq!(window.as_str(), text);
            assert_eq!(window.to_string(), text);
        }
    }

    #[test]
    fn malformed_windows_are_rejected() {
        for bad in [
            "",
            "24",
            "h",
            "24H",
            "1d",
            "24 h",
            " 24h",
            "24h ",
            "-1h",
            "+1h",
            "1.5h",
            "300ms",
            "1h30",
            "banana",
            "24hours",
            "\u{0661}h",
            "99999999999999999999s",
            "5124095576030432h",
            "1s000000000000000000000000000000",
        ] {
            assert_eq!(
                bad.parse::<CompletionWindow>(),
                Err(CompletionWindowError::Malformed),
                "{bad:?}"
            );
        }
        let longest = format!("{}s", "0".repeat(31));
        assert_eq!(longest.parse::<CompletionWindow>().unwrap().seconds(), 0);
        let too_long = format!("{}s", "0".repeat(32));
        assert!(too_long.parse::<CompletionWindow>().is_err());
        assert_eq!(
            "18446744073709551615s"
                .parse::<CompletionWindow>()
                .unwrap()
                .seconds(),
            u64::MAX
        );
        assert!(
            "18446744073709551615s1s"
                .parse::<CompletionWindow>()
                .is_err()
        );
    }

    #[test]
    fn default_bounds_are_one_second_to_thirty_days() {
        let bounds = CompletionWindowBounds::default();
        assert_eq!(
            bounds,
            CompletionWindowBounds::new(
                CompletionWindowBounds::DEFAULT_MIN,
                CompletionWindowBounds::DEFAULT_MAX
            )
            .unwrap()
        );
        for ok in ["1s", "24h", "720h", "2592000s"] {
            assert_eq!(bounds.parse(ok).unwrap().as_str(), ok);
        }
        let out_of_range = CompletionWindowError::OutOfRange {
            min_seconds: 1,
            max_seconds: 2_592_000,
        };
        for bad in ["0s", "721h", "2592001s"] {
            assert_eq!(bounds.parse(bad), Err(out_of_range), "{bad}");
        }
        assert_eq!(bounds.parse("1d"), Err(CompletionWindowError::Malformed));
        assert_eq!(
            out_of_range.to_string(),
            "must be between 1 and 2592000 seconds"
        );
    }

    #[test]
    fn custom_bounds_are_validated() {
        let bounds =
            CompletionWindowBounds::new(Duration::from_secs(60), Duration::from_millis(3_600_900))
                .unwrap();
        assert!(bounds.parse("59s").is_err());
        assert!(bounds.parse("1m").is_ok());
        assert!(bounds.parse("1h").is_ok());
        assert!(
            bounds.parse("1h1s").is_err(),
            "sub-second bounds are dropped"
        );
        CompletionWindowBounds::new(Duration::from_secs(5), Duration::from_secs(5)).unwrap();
        assert_eq!(
            CompletionWindowBounds::new(Duration::from_millis(999), Duration::from_secs(5)),
            Err(CompletionWindowBoundsError::ZeroMinimum)
        );
        assert_eq!(
            CompletionWindowBounds::new(Duration::from_secs(6), Duration::from_secs(5)),
            Err(CompletionWindowBoundsError::MinimumAboveMaximum)
        );
        let widest =
            CompletionWindowBounds::new(Duration::from_secs(1), CompletionWindowBounds::LIMIT)
                .unwrap();
        assert!(widest.parse("8784h").is_ok());
        assert!(widest.parse("8785h").is_err());
        assert!(widest.parse("18446744073709551615s").is_err());
        for huge in [
            CompletionWindowBounds::LIMIT + Duration::from_secs(1),
            Duration::from_secs(u64::MAX),
            Duration::MAX,
        ] {
            assert_eq!(
                CompletionWindowBounds::new(Duration::from_secs(1), huge),
                Err(CompletionWindowBoundsError::MaximumTooLarge),
                "{huge:?}"
            );
        }
    }

    #[test]
    fn string_conversions() {
        let window = CompletionWindow::try_from("2h".to_owned()).unwrap();
        assert_eq!(window.seconds(), 7_200);
        assert_eq!(String::from(window), "2h");
        assert!(CompletionWindow::try_from("2x".to_owned()).is_err());
    }
}
