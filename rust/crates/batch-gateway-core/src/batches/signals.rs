//! Hints that batches changed, delivered to the worker by whatever watches
//! the catalog, so it does not wait out a poll interval.
//!
//! A hint never carries state: a woken waiter reads the catalog as it would
//! after a poll. A waiter subscribes before it reads, so a hint sent while it
//! reads wakes it afterwards:
//!
//! ```text
//!  subscribe ──▶ read catalog ──▶ wait ──hint or poll interval──▶ read catalog ...
//!                     ▲                                               │
//!                     └───────────────────────────────────────────────┘
//! ```
//!
//! Without a sender of hints, waiters only ever poll.

use std::sync::Arc;

use async_trait::async_trait;
use tokio::sync::watch;

use crate::batches::model::BatchId;

/// What sends hints into [`BatchSignals`], such as a database listener.
#[async_trait]
pub trait SignalSource: Send + Sync {
    /// Whether hints are being delivered, updated as that changes.
    fn connected(&self) -> watch::Receiver<bool>;

    /// Stop sending hints and release what the source holds.
    async fn close(&self);
}

/// The latest cancellation hint.
#[derive(Clone, Debug, Default)]
struct CancelHint {
    /// Hints sent so far.
    sent: u64,
    /// The batch the latest hint names; `None` when it may be any batch.
    batch: Option<BatchId>,
}

/// Sends and subscribes to batch hints. Clones share the same hints.
#[derive(Clone, Debug)]
pub struct BatchSignals {
    /// Generation bumped by every creation hint.
    created: Arc<watch::Sender<u64>>,
    /// The latest cancellation hint.
    cancelled: Arc<watch::Sender<CancelHint>>,
}

impl Default for BatchSignals {
    fn default() -> Self {
        Self::new()
    }
}

impl BatchSignals {
    /// Signals no waiter has seen.
    #[must_use]
    pub fn new() -> Self {
        Self {
            created: Arc::new(watch::Sender::new(0)),
            cancelled: Arc::new(watch::Sender::new(CancelHint::default())),
        }
    }

    /// A batch was created and may be claimable.
    pub fn notify_created(&self) {
        self.created
            .send_modify(|generation| *generation = generation.wrapping_add(1));
    }

    /// Cancellation of `batch` was requested; `None` when the batch is not
    /// known.
    pub fn notify_cancelled(&self, batch: Option<BatchId>) {
        self.cancelled.send_modify(|hint| {
            hint.sent = hint.sent.wrapping_add(1);
            hint.batch = batch;
        });
    }

    /// Hints may have been missed: wake every waiter.
    pub fn notify_all(&self) {
        self.notify_created();
        self.notify_cancelled(None);
    }

    /// A waiter for creation hints sent from now on.
    #[must_use]
    pub fn subscribe_created(&self) -> CreatedWaiter {
        CreatedWaiter(self.created.subscribe())
    }

    /// A waiter for cancellation hints sent from now on.
    #[must_use]
    pub fn subscribe_cancelled(&self) -> CancelWaiter {
        let rx = self.cancelled.subscribe();
        let seen = rx.borrow().sent;
        CancelWaiter { rx, seen }
    }
}

/// Waits for creation hints.
#[derive(Debug)]
pub struct CreatedWaiter(watch::Receiver<u64>);

impl CreatedWaiter {
    /// Forget the hints sent so far; call it before reading the catalog.
    pub fn mark_seen(&mut self) {
        self.0.borrow_and_update();
    }

    /// Resolve once a hint not yet marked seen exists.
    pub async fn wait(&mut self) {
        if self.0.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}

/// Waits for cancellation hints that may concern one batch.
#[derive(Clone, Debug)]
pub struct CancelWaiter {
    /// The hints.
    rx: watch::Receiver<CancelHint>,
    /// Hints sent when this waiter last looked.
    seen: u64,
}

impl CancelWaiter {
    /// Resolve at the next hint naming `batch`, naming no batch, or arriving
    /// together with others this waiter did not see one by one.
    pub async fn wait_for(&mut self, batch: &BatchId) {
        loop {
            if self.rx.changed().await.is_err() {
                std::future::pending::<()>().await;
            }
            let matched = {
                let hint = self.rx.borrow_and_update();
                let skipped = hint.sent.wrapping_sub(self.seen) > 1;
                self.seen = hint.sent;
                skipped || hint.batch.as_ref().is_none_or(|named| named == batch)
            };
            if matched {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::batches::{model::BatchId, signals::BatchSignals};

    fn bid(n: u8) -> BatchId {
        format!("batch_{n:032x}").parse().unwrap()
    }

    async fn resolves(future: impl Future<Output = ()>) -> bool {
        tokio::time::timeout(Duration::from_millis(50), future)
            .await
            .is_ok()
    }

    #[tokio::test]
    async fn a_creation_hint_after_marking_wakes_and_one_before_does_not() {
        let signals = BatchSignals::new();
        signals.notify_created();
        let mut waiter = signals.subscribe_created();
        assert!(!resolves(waiter.wait()).await, "hints before subscribing");
        signals.notify_created();
        signals.notify_created();
        assert!(resolves(waiter.wait()).await);
        assert!(!resolves(waiter.wait()).await, "two hints wake once");
        signals.notify_created();
        waiter.mark_seen();
        assert!(!resolves(waiter.wait()).await, "seen before the read");
        signals.notify_created();
        assert!(resolves(waiter.wait()).await);
    }

    #[tokio::test]
    async fn cancellation_hints_wake_only_the_named_batch() {
        let signals = BatchSignals::new();
        let mut mine = signals.subscribe_cancelled();
        let mut other = signals.subscribe_cancelled();
        signals.notify_cancelled(Some(bid(1)));
        assert!(resolves(mine.wait_for(&bid(1))).await);
        assert!(!resolves(other.wait_for(&bid(2))).await);
        signals.notify_cancelled(None);
        assert!(resolves(mine.wait_for(&bid(1))).await, "an unnamed hint");
        assert!(resolves(other.wait_for(&bid(2))).await);
    }

    #[tokio::test]
    async fn coalesced_cancellation_hints_wake_every_waiter() {
        let signals = BatchSignals::new();
        let mut waiter = signals.subscribe_cancelled();
        signals.notify_cancelled(Some(bid(2)));
        signals.notify_cancelled(Some(bid(3)));
        assert!(
            resolves(waiter.wait_for(&bid(1))).await,
            "a hint for bid(1) may have been overwritten"
        );
        let mut late = signals.subscribe_cancelled();
        signals.notify_cancelled(Some(bid(2)));
        assert!(!resolves(late.wait_for(&bid(1))).await);
    }

    #[tokio::test]
    async fn notify_all_wakes_both_kinds() {
        let signals = BatchSignals::new();
        let mut created = signals.subscribe_created();
        let mut cancelled = signals.subscribe_cancelled();
        signals.notify_all();
        assert!(resolves(created.wait()).await);
        assert!(resolves(cancelled.wait_for(&bid(9))).await);
    }
}
