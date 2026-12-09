// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 Praxis Contributors

//! Error classification and bounded retry for Postgres operations.

use std::{
    future::Future,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use batch_gateway_core::files::catalog::{BackendFailure, CatalogBackendError};

/// Classify a Postgres SQLSTATE code.
///
/// ```text
/// 08 connection exception, 53 insufficient resources,
/// 57P03 cannot connect now                              Unavailable
/// 40 transaction rollback, 55P03 lock not available,
/// 57014 query canceled (statement timeout),
/// 57P01/57P02 shutdown, 25006 read-only transaction
/// (failover), 58 system error                           Retryable
/// anything else, such as 22 data exception or 23
/// integrity violation                                   NonRetryable
/// ```
pub(crate) fn classify_code(code: &str) -> BackendFailure {
    match (code.get(..2), code) {
        (Some("08" | "53"), _) | (_, "57P03") => BackendFailure::Unavailable,
        (Some("40" | "58"), _) | (_, "55P03" | "57014" | "57P01" | "57P02" | "25006") => {
            BackendFailure::Retryable
        }
        _ => BackendFailure::NonRetryable,
    }
}

/// Classify a `sqlx` error. Pool exhaustion is unavailable; IO, TLS and
/// protocol failures and rolled-back transactions are retryable.
pub(crate) fn classify(err: &sqlx::Error) -> BackendFailure {
    match err {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed => BackendFailure::Unavailable,
        sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::Protocol(_) => {
            BackendFailure::Retryable
        }
        sqlx::Error::Database(db) => db
            .code()
            .as_deref()
            .map_or(BackendFailure::NonRetryable, classify_code),
        _ => BackendFailure::NonRetryable,
    }
}

/// A non-retryable error for a value that cannot be represented or decoded.
pub(crate) fn invalid(message: impl Into<String>) -> CatalogBackendError {
    CatalogBackendError::new(BackendFailure::NonRetryable, message)
}

/// Maximum attempts per retried operation, including the first.
pub(crate) const MAX_ATTEMPTS: u32 = 3;

/// Backoff before the first retry.
pub(crate) const BASE_BACKOFF: Duration = Duration::from_millis(50);

/// Upper bound of the backoff, before jitter.
pub(crate) const MAX_BACKOFF: Duration = Duration::from_millis(500);

/// Run `op`, retrying while it fails retryably, up to [`MAX_ATTEMPTS`].
/// Each attempt opens its own transaction. Only operations that are
/// idempotent by state check may be retried.
pub(crate) async fn with_retry<T, F, Fut>(mut op: F) -> Result<T, CatalogBackendError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, CatalogBackendError>>,
{
    let mut attempts = 0;
    loop {
        attempts += 1;
        match op().await {
            Ok(value) => return Ok(value),
            Err(err) if err.failure == BackendFailure::Retryable && attempts < MAX_ATTEMPTS => {
                tokio::time::sleep(backoff_delay(attempts)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

/// Exponential backoff with wall-clock jitter of up to half the delay, for
/// the `failed_attempts`-th failed attempt.
pub(crate) fn backoff_delay(failed_attempts: u32) -> Duration {
    let shift = failed_attempts.saturating_sub(1).min(4);
    let capped = BASE_BACKOFF.saturating_mul(1 << shift).min(MAX_BACKOFF);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_nanos())
        .unwrap_or_default();
    let max_jitter_millis = capped.as_millis() / 2;
    let jitter_millis = nanos
        .checked_rem(max_jitter_millis + 1)
        .and_then(|jitter| u64::try_from(jitter).ok())
        .unwrap_or_default();
    capped.saturating_add(Duration::from_millis(jitter_millis))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU32, Ordering};

    use batch_gateway_core::files::catalog::{BackendFailure, CatalogBackendError};

    use crate::retry::{
        BASE_BACKOFF, MAX_ATTEMPTS, MAX_BACKOFF, backoff_delay, classify, classify_code, with_retry,
    };

    #[test]
    fn sqlstate_codes_classify() {
        for code in [
            "40001", "40P01", "55P03", "57P01", "57P02", "57014", "25006", "58030",
        ] {
            assert_eq!(classify_code(code), BackendFailure::Retryable, "{code}");
        }
        for code in ["08006", "08001", "53300", "53200", "57P03"] {
            assert_eq!(classify_code(code), BackendFailure::Unavailable, "{code}");
        }
        for code in [
            "23505", "23514", "22021", "22P05", "42601", "42P01", "25001", "",
        ] {
            assert_eq!(classify_code(code), BackendFailure::NonRetryable, "{code}");
        }
        assert_eq!(
            classify(&sqlx::Error::Protocol("unexpected message".to_owned())),
            BackendFailure::Retryable
        );
        assert_eq!(
            classify(&sqlx::Error::PoolTimedOut),
            BackendFailure::Unavailable
        );
        assert_eq!(
            classify(&sqlx::Error::PoolClosed),
            BackendFailure::Unavailable
        );
        let io = std::io::Error::other("connection reset by peer");
        assert_eq!(classify(&sqlx::Error::Io(io)), BackendFailure::Retryable);
        assert_eq!(
            classify(&sqlx::Error::RowNotFound),
            BackendFailure::NonRetryable
        );
    }

    #[tokio::test]
    async fn retry_succeeds_after_transient_failures() {
        let attempts = AtomicU32::new(0);
        let result = with_retry(|| {
            let count = attempts.fetch_add(1, Ordering::SeqCst);
            async move {
                if count < 2 {
                    Err(CatalogBackendError::new(
                        BackendFailure::Retryable,
                        "deadlock",
                    ))
                } else {
                    Ok(count)
                }
            }
        })
        .await;
        assert_eq!(result.unwrap(), 2);
        assert_eq!(attempts.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn retry_gives_up_after_max_attempts() {
        let attempts = AtomicU32::new(0);
        let err = with_retry(|| {
            attempts.fetch_add(1, Ordering::SeqCst);
            async { Err::<(), _>(CatalogBackendError::new(BackendFailure::Retryable, "x")) }
        })
        .await
        .unwrap_err();
        assert_eq!(err.failure, BackendFailure::Retryable);
        assert_eq!(attempts.load(Ordering::SeqCst), MAX_ATTEMPTS);
    }

    #[tokio::test]
    async fn non_retryable_and_unavailable_fail_without_retry() {
        for failure in [BackendFailure::NonRetryable, BackendFailure::Unavailable] {
            let attempts = AtomicU32::new(0);
            let err = with_retry(|| {
                attempts.fetch_add(1, Ordering::SeqCst);
                async move { Err::<(), _>(CatalogBackendError::new(failure, "x")) }
            })
            .await
            .unwrap_err();
            assert_eq!(err.failure, failure);
            assert_eq!(attempts.load(Ordering::SeqCst), 1);
        }
    }

    #[test]
    fn backoff_stays_capped() {
        for attempts in 0..10 {
            let delay = backoff_delay(attempts);
            let max = MAX_BACKOFF + MAX_BACKOFF / 2;
            assert!(
                delay <= max,
                "attempt {attempts}: {delay:?} exceeds {max:?}"
            );
            assert!(
                delay >= BASE_BACKOFF,
                "attempt {attempts}: {delay:?} below base"
            );
        }
    }
}
