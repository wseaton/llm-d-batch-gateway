//! Keyset pagination shared by list operations.
//!
//! A list query fetches one row more than its limit; [`Page::from_overfetched`]
//! turns that result into a page and its `has_more` flag.

use serde::Deserialize;
use utoipa::ToSchema;

/// Direction of `(created_at, id)` ordering.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum SortOrder {
    /// Oldest first.
    Asc,
    /// Newest first.
    #[default]
    Desc,
}

/// One page of a keyset-paginated list.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Page<T> {
    /// Items in requested order.
    pub data: Vec<T>,
    /// Whether another page follows this one.
    pub has_more: bool,
}

impl<T> Page<T> {
    /// Build a page from up to `limit + 1` rows fetched in order: the extra
    /// row only proves that another page follows and is dropped.
    #[must_use]
    pub fn from_overfetched(mut rows: Vec<T>, limit: u32) -> Self {
        let limit = usize::try_from(limit).unwrap_or(usize::MAX);
        let has_more = rows.len() > limit;
        rows.truncate(limit);
        Self {
            data: rows,
            has_more,
        }
    }

    /// Number of rows to fetch for a page of `limit` items.
    #[must_use]
    pub fn fetch_size(limit: u32) -> i64 {
        i64::from(limit) + 1
    }

    /// Convert every item, keeping `has_more`.
    #[must_use]
    pub fn map<U>(self, f: impl FnMut(T) -> U) -> Page<U> {
        Page {
            data: self.data.into_iter().map(f).collect(),
            has_more: self.has_more,
        }
    }
}

/// Reject optional `limit` query values outside `MIN..=MAX`.
pub(crate) fn deserialize_limit<'de, const MIN: u32, const MAX: u32, D>(
    deserializer: D,
) -> Result<Option<u32>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let limit = Option::<u32>::deserialize(deserializer)?;
    if let Some(value) = limit
        && !(MIN..=MAX).contains(&value)
    {
        return Err(serde::de::Error::custom(format!(
            "limit must be between {MIN} and {MAX}"
        )));
    }
    Ok(limit)
}

#[cfg(test)]
mod tests {
    use crate::pagination::{Page, SortOrder};

    #[test]
    fn overfetched_rows_set_has_more_and_are_dropped() {
        assert_eq!(
            Page::from_overfetched(vec![1, 2, 3], 2),
            Page {
                data: vec![1, 2],
                has_more: true
            }
        );
        assert_eq!(
            Page::from_overfetched(vec![1, 2], 2),
            Page {
                data: vec![1, 2],
                has_more: false
            }
        );
        assert_eq!(
            Page::from_overfetched(vec![1], 2),
            Page {
                data: vec![1],
                has_more: false
            }
        );
        assert_eq!(
            Page::from_overfetched(Vec::<u8>::new(), 5),
            Page {
                data: vec![],
                has_more: false
            }
        );
        assert_eq!(
            Page::from_overfetched(vec![1], 0),
            Page {
                data: vec![],
                has_more: true
            }
        );
    }

    #[test]
    fn fetch_size_is_one_past_the_limit() {
        assert_eq!(Page::<u8>::fetch_size(0), 1);
        assert_eq!(Page::<u8>::fetch_size(10_000), 10_001);
        assert_eq!(Page::<u8>::fetch_size(u32::MAX), i64::from(u32::MAX) + 1);
    }

    #[test]
    fn map_keeps_has_more() {
        let page = Page {
            data: vec![1, 2],
            has_more: true,
        }
        .map(|n| n * 10);
        assert_eq!(
            page,
            Page {
                data: vec![10, 20],
                has_more: true
            }
        );
    }

    #[test]
    fn sort_order_defaults_to_desc_and_parses_snake_case() {
        assert_eq!(SortOrder::default(), SortOrder::Desc);
        assert_eq!(
            serde_json::from_value::<SortOrder>(serde_json::json!("asc")).unwrap(),
            SortOrder::Asc
        );
        assert_eq!(
            serde_json::from_value::<SortOrder>(serde_json::json!("desc")).unwrap(),
            SortOrder::Desc
        );
        assert!(serde_json::from_value::<SortOrder>(serde_json::json!("ASC")).is_err());
        assert!(serde_json::from_value::<SortOrder>(serde_json::json!("sideways")).is_err());
    }
}
