//! UTC timestamps as nanoseconds since the Unix epoch, parsed from and
//! formatted as RFC 3339.

use std::time::{SystemTime, UNIX_EPOCH};

/// Nanoseconds since the Unix epoch, UTC.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Nanos(pub i128);

impl Nanos {
    /// The current time.
    pub fn now() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| elapsed.as_nanos())
            .unwrap_or_default();
        Self(i128::try_from(nanos).unwrap_or(i128::MAX))
    }

    /// This time plus `nanos` nanoseconds.
    pub fn plus_nanos(self, nanos: i128) -> Self {
        Self(self.0 + nanos)
    }

    /// This time plus `millis` milliseconds.
    pub fn plus_millis(self, millis: u64) -> Self {
        Self(self.0 + i128::from(millis) * 1_000_000)
    }

    /// Parses `YYYY-MM-DDTHH:MM:SS[.fraction]Z`, the form Vector writes.
    pub fn parse(text: &str) -> Option<Self> {
        let text = text.strip_suffix('Z')?;
        let (date, time) = text.split_once('T')?;
        let mut date = date.splitn(3, '-');
        let year: i64 = date.next()?.parse().ok()?;
        let month: u32 = date.next()?.parse().ok()?;
        let day: u32 = date.next()?.parse().ok()?;
        let (clock, fraction) = time.split_once('.').unwrap_or((time, ""));
        let mut clock = clock.splitn(3, ':');
        let hour: i64 = clock.next()?.parse().ok()?;
        let minute: i64 = clock.next()?.parse().ok()?;
        let second: i64 = clock.next()?.parse().ok()?;
        if !(1..=12).contains(&month)
            || !(1..=31).contains(&day)
            || hour > 23
            || minute > 59
            || second > 60
            || fraction.len() > 9
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }
        let nanos: i128 = if fraction.is_empty() {
            0
        } else {
            let digits: i128 = fraction.parse().ok()?;
            let scale = 9 - u32::try_from(fraction.len()).ok()?;
            digits * 10_i128.pow(scale)
        };
        let seconds =
            days_from_civil(year, month, day) * 86_400 + hour * 3_600 + minute * 60 + second;
        Some(Self(i128::from(seconds) * 1_000_000_000 + nanos))
    }

    /// `YYYY-MM-DDTHH:MM:SS.mmmZ`.
    pub fn rfc3339_millis(self) -> String {
        let (date, (hour, minute, second), nanos) = self.split();
        format!(
            "{date}T{hour:02}:{minute:02}:{second:02}.{:03}Z",
            nanos / 1_000_000
        )
    }

    /// `YYYYMMDDTHHMMSSZ`, for directory names.
    pub fn compact(self) -> String {
        let (date, (hour, minute, second), _) = self.split();
        format!("{}T{hour:02}{minute:02}{second:02}Z", date.replace('-', ""))
    }

    /// The civil date, the time of day and the nanoseconds of the second.
    fn split(self) -> (String, (i128, i128, i128), i128) {
        let seconds = self.0.div_euclid(1_000_000_000);
        let nanos = self.0.rem_euclid(1_000_000_000);
        let days = seconds.div_euclid(86_400);
        let of_day = seconds.rem_euclid(86_400);
        let (year, month, day) = civil_from_days(i64::try_from(days).unwrap_or_default());
        (
            format!("{year:04}-{month:02}-{day:02}"),
            (of_day / 3_600, of_day % 3_600 / 60, of_day % 60),
            nanos,
        )
    }
}

/// Days since 1970-01-01 of a proleptic Gregorian date (Howard Hinnant's
/// `days_from_civil`).
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let year = if month <= 2 { year - 1 } else { year };
    let era = year.div_euclid(400);
    let year_of_era = year - era * 400;
    let month = i64::from(month);
    let day_of_year =
        (153 * (if month > 2 { month - 3 } else { month + 9 }) + 2) / 5 + i64::from(day) - 1;
    let day_of_era = year_of_era * 365 + year_of_era / 4 - year_of_era / 100 + day_of_year;
    era * 146_097 + day_of_era - 719_468
}

/// The proleptic Gregorian date `days` after 1970-01-01 (Howard Hinnant's
/// `civil_from_days`).
fn civil_from_days(days: i64) -> (i64, i64, i64) {
    let days = days + 719_468;
    let era = days.div_euclid(146_097);
    let day_of_era = days - era * 146_097;
    let year_of_era =
        (day_of_era - day_of_era / 1_460 + day_of_era / 36_524 - day_of_era / 146_096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let shifted_month = (5 * day_of_year + 2) / 153;
    let day = day_of_year - (153 * shifted_month + 2) / 5 + 1;
    let month = if shifted_month < 10 {
        shifted_month + 3
    } else {
        shifted_month - 9
    };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    (year, month, day)
}

#[cfg(test)]
mod tests {
    use crate::clock::Nanos;

    #[test]
    fn parses_vector_timestamps() {
        let at = Nanos::parse("2026-12-09T21:08:29.448288512Z").unwrap();
        assert_eq!(at.0, 1_796_850_509_448_288_512);
        assert_eq!(
            Nanos::parse("2026-12-09T21:08:29.448Z").unwrap().0,
            1_796_850_509_448_000_000
        );
        assert_eq!(Nanos::parse("1970-01-01T00:00:00Z").unwrap().0, 0);
        assert_eq!(
            Nanos::parse("2000-02-29T12:00:00Z").unwrap().0,
            951_825_600 * 1_000_000_000
        );
        assert!(
            Nanos::parse("2026-12-09T21:08:29.4Z").unwrap()
                < Nanos::parse("2026-12-09T21:08:29.448288512Z").unwrap()
        );
        for invalid in [
            "2026-12-09T21:08:29",
            "2026-13-09T21:08:29Z",
            "2026-12-09 21:08:29Z",
            "2026-12-09T21:08:29.1234567890Z",
            "2026-12-09T21:08:29.12a4Z",
        ] {
            assert_eq!(Nanos::parse(invalid), None, "{invalid}");
        }
    }

    #[test]
    fn formats_round_trip() {
        let at = Nanos::parse("2026-12-09T21:08:29.448288512Z").unwrap();
        assert_eq!(at.rfc3339_millis(), "2026-12-09T21:08:29.448Z");
        assert_eq!(at.compact(), "20261209T210829Z");
        assert_eq!(
            Nanos::parse("1999-12-31T23:59:59.999Z")
                .unwrap()
                .plus_millis(1)
                .rfc3339_millis(),
            "2000-01-01T00:00:00.000Z"
        );
        let now = Nanos::now();
        let millis = Nanos(now.0 - now.0 % 1_000_000);
        assert_eq!(Nanos::parse(&now.rfc3339_millis()), Some(millis));
    }
}
