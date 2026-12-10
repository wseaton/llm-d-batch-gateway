//! Sources of time and randomness the wire depends on: the clock that turns deadlines into TTLs
//! and orders SQL rows, and the generator of request and claim-owner tokens.

use std::fmt::Debug;
use std::time::{Duration, SystemTime};

use crate::wire::RequestToken;

/// Reads the current wall-clock time.
pub trait Clock: Debug + Send + Sync {
    /// The current time.
    fn now(&self) -> SystemTime;
}

/// The operating system's wall clock.
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> SystemTime {
        SystemTime::now()
    }
}

/// Draws the 16-byte tokens that name a request generation or a result-claim owner. Production
/// implementations must use a cryptographically secure random source: tokens from different
/// producers sharing a queue must never collide.
pub trait TokenSource: Debug + Send + Sync {
    /// A fresh token.
    ///
    /// # Errors
    ///
    /// Fails when the random source is unavailable.
    fn token(&self) -> std::io::Result<RequestToken>;
}

/// Tokens of 16 bytes from the OpenSSL random generator.
#[derive(Debug, Clone, Copy, Default)]
pub struct OpensslTokens;

impl TokenSource for OpensslTokens {
    fn token(&self) -> std::io::Result<RequestToken> {
        let mut bytes = [0u8; 16];
        openssl::rand::rand_bytes(&mut bytes).map_err(std::io::Error::other)?;
        Ok(RequestToken::from_bytes(bytes))
    }
}

/// Convert `duration` to milliseconds, clamped to at least 1 ms.
pub(crate) fn millis(duration: Duration) -> i64 {
    i64::try_from(duration.as_millis())
        .unwrap_or(i64::MAX)
        .max(1)
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, SystemTime};

    use std::collections::HashSet;

    use crate::clock::{Clock, OpensslTokens, SystemClock, TokenSource};
    use crate::wire::RequestToken;

    #[test]
    fn system_clock_reads_the_wall_clock() {
        let before = SystemTime::now();
        let read = SystemClock.now();
        let after = SystemTime::now();
        assert!(before <= read && read <= after + Duration::from_millis(1));
    }

    #[test]
    fn openssl_tokens_are_distinct_well_formed_hex() {
        let tokens: HashSet<RequestToken> =
            (0..1_000).map(|_| OpensslTokens.token().unwrap()).collect();
        assert_eq!(tokens.len(), 1_000);
        for token in &tokens {
            assert_eq!(token.as_str().parse::<RequestToken>().as_ref(), Ok(token));
        }
    }
}
