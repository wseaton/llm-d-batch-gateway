//! Worker counters, read by the binary's metrics exporter.

use std::sync::atomic::{AtomicU64, Ordering};

/// Monotonic counters of one worker, plus the number of batches it is
/// processing.
#[derive(Debug, Default)]
pub struct WorkerMetrics {
    /// See [`WorkerMetricsSnapshot::batches_claimed`].
    batches_claimed: AtomicU64,
    /// See [`WorkerMetricsSnapshot::batches_completed`].
    batches_completed: AtomicU64,
    /// See [`WorkerMetricsSnapshot::batches_failed`].
    batches_failed: AtomicU64,
    /// See [`WorkerMetricsSnapshot::batches_expired`].
    batches_expired: AtomicU64,
    /// See [`WorkerMetricsSnapshot::batches_cancelled`].
    batches_cancelled: AtomicU64,
    /// See [`WorkerMetricsSnapshot::leases_lost`].
    leases_lost: AtomicU64,
    /// See [`WorkerMetricsSnapshot::active_batches`].
    active_batches: AtomicU64,
    /// See [`WorkerMetricsSnapshot::lines_ingested`].
    lines_ingested: AtomicU64,
    /// See [`WorkerMetricsSnapshot::requests_enqueued`].
    requests_enqueued: AtomicU64,
    /// See [`WorkerMetricsSnapshot::submits_unknown`].
    submits_unknown: AtomicU64,
    /// See [`WorkerMetricsSnapshot::submits_rejected`].
    submits_rejected: AtomicU64,
    /// See [`WorkerMetricsSnapshot::lines_failed_unrouted`].
    lines_failed_unrouted: AtomicU64,
    /// See [`WorkerMetricsSnapshot::results_received`].
    results_received: AtomicU64,
    /// See [`WorkerMetricsSnapshot::results_recorded`].
    results_recorded: AtomicU64,
    /// See [`WorkerMetricsSnapshot::results_discarded`].
    results_discarded: AtomicU64,
    /// See [`WorkerMetricsSnapshot::results_unparsable`].
    results_unparsable: AtomicU64,
    /// See [`WorkerMetricsSnapshot::bodies_spilled`].
    bodies_spilled: AtomicU64,
    /// See [`WorkerMetricsSnapshot::output_files_created`].
    output_files_created: AtomicU64,
    /// See [`WorkerMetricsSnapshot::pass_through_headers_dropped`].
    pass_through_headers_dropped: AtomicU64,
}

/// A point-in-time copy of [`WorkerMetrics`].
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct WorkerMetricsSnapshot {
    /// Batches claimed.
    pub batches_claimed: u64,
    /// Batches moved to `completed`.
    pub batches_completed: u64,
    /// Batches moved to `failed`.
    pub batches_failed: u64,
    /// Batches moved to `expired`.
    pub batches_expired: u64,
    /// Batches moved to `cancelled`.
    pub batches_cancelled: u64,
    /// Batches whose ownership was lost to another worker or released.
    pub leases_lost: u64,
    /// Batches being processed now.
    pub active_batches: u64,
    /// Input lines recorded in the ledger.
    pub lines_ingested: u64,
    /// Requests the transport confirmed.
    pub requests_enqueued: u64,
    /// Submissions with an unknown outcome, retried with the same token.
    pub submits_unknown: u64,
    /// Submissions the transport rejected.
    pub submits_rejected: u64,
    /// Lines failed because their model has no route.
    pub lines_failed_unrouted: u64,
    /// Results leased from the result route.
    pub results_received: u64,
    /// Results recorded in the ledger.
    pub results_recorded: u64,
    /// Results acknowledged without being recorded: duplicates, stale
    /// generations and unknown requests.
    pub results_discarded: u64,
    /// Results that did not parse.
    pub results_unparsable: u64,
    /// Response bodies written to the byte store.
    pub bodies_spilled: u64,
    /// Output and error files created.
    pub output_files_created: u64,
    /// Opened pass-through headers dropped because they are not on the
    /// allowlist or are hop-by-hop or framing headers.
    pub pass_through_headers_dropped: u64,
}

/// A counter of [`WorkerMetrics`].
#[derive(Clone, Copy, Debug)]
pub(crate) enum Counter {
    /// [`WorkerMetricsSnapshot::batches_claimed`].
    BatchesClaimed,
    /// [`WorkerMetricsSnapshot::batches_completed`].
    BatchesCompleted,
    /// [`WorkerMetricsSnapshot::batches_failed`].
    BatchesFailed,
    /// [`WorkerMetricsSnapshot::batches_expired`].
    BatchesExpired,
    /// [`WorkerMetricsSnapshot::batches_cancelled`].
    BatchesCancelled,
    /// [`WorkerMetricsSnapshot::leases_lost`].
    LeasesLost,
    /// [`WorkerMetricsSnapshot::lines_ingested`].
    LinesIngested,
    /// [`WorkerMetricsSnapshot::requests_enqueued`].
    RequestsEnqueued,
    /// [`WorkerMetricsSnapshot::submits_unknown`].
    SubmitsUnknown,
    /// [`WorkerMetricsSnapshot::submits_rejected`].
    SubmitsRejected,
    /// [`WorkerMetricsSnapshot::lines_failed_unrouted`].
    LinesFailedUnrouted,
    /// [`WorkerMetricsSnapshot::results_received`].
    ResultsReceived,
    /// [`WorkerMetricsSnapshot::results_recorded`].
    ResultsRecorded,
    /// [`WorkerMetricsSnapshot::results_discarded`].
    ResultsDiscarded,
    /// [`WorkerMetricsSnapshot::results_unparsable`].
    ResultsUnparsable,
    /// [`WorkerMetricsSnapshot::bodies_spilled`].
    BodiesSpilled,
    /// [`WorkerMetricsSnapshot::output_files_created`].
    OutputFilesCreated,
    /// [`WorkerMetricsSnapshot::pass_through_headers_dropped`].
    PassThroughHeadersDropped,
}

impl WorkerMetrics {
    /// The atomic behind `counter`.
    const fn counter(&self, counter: Counter) -> &AtomicU64 {
        match counter {
            Counter::BatchesClaimed => &self.batches_claimed,
            Counter::BatchesCompleted => &self.batches_completed,
            Counter::BatchesFailed => &self.batches_failed,
            Counter::BatchesExpired => &self.batches_expired,
            Counter::BatchesCancelled => &self.batches_cancelled,
            Counter::LeasesLost => &self.leases_lost,
            Counter::LinesIngested => &self.lines_ingested,
            Counter::RequestsEnqueued => &self.requests_enqueued,
            Counter::SubmitsUnknown => &self.submits_unknown,
            Counter::SubmitsRejected => &self.submits_rejected,
            Counter::LinesFailedUnrouted => &self.lines_failed_unrouted,
            Counter::ResultsReceived => &self.results_received,
            Counter::ResultsRecorded => &self.results_recorded,
            Counter::ResultsDiscarded => &self.results_discarded,
            Counter::ResultsUnparsable => &self.results_unparsable,
            Counter::BodiesSpilled => &self.bodies_spilled,
            Counter::OutputFilesCreated => &self.output_files_created,
            Counter::PassThroughHeadersDropped => &self.pass_through_headers_dropped,
        }
    }

    /// Add `n` to `counter`.
    pub(crate) fn add(&self, counter: Counter, n: u64) {
        self.counter(counter).fetch_add(n, Ordering::Relaxed);
    }

    /// Record the number of batches being processed.
    pub(crate) fn set_active(&self, active: usize) {
        self.active_batches
            .store(u64::try_from(active).unwrap_or(u64::MAX), Ordering::Relaxed);
    }

    /// The current values.
    #[must_use]
    pub fn snapshot(&self) -> WorkerMetricsSnapshot {
        let read = |counter| self.counter(counter).load(Ordering::Relaxed);
        WorkerMetricsSnapshot {
            batches_claimed: read(Counter::BatchesClaimed),
            batches_completed: read(Counter::BatchesCompleted),
            batches_failed: read(Counter::BatchesFailed),
            batches_expired: read(Counter::BatchesExpired),
            batches_cancelled: read(Counter::BatchesCancelled),
            leases_lost: read(Counter::LeasesLost),
            active_batches: self.active_batches.load(Ordering::Relaxed),
            lines_ingested: read(Counter::LinesIngested),
            requests_enqueued: read(Counter::RequestsEnqueued),
            submits_unknown: read(Counter::SubmitsUnknown),
            submits_rejected: read(Counter::SubmitsRejected),
            lines_failed_unrouted: read(Counter::LinesFailedUnrouted),
            results_received: read(Counter::ResultsReceived),
            results_recorded: read(Counter::ResultsRecorded),
            results_discarded: read(Counter::ResultsDiscarded),
            results_unparsable: read(Counter::ResultsUnparsable),
            bodies_spilled: read(Counter::BodiesSpilled),
            output_files_created: read(Counter::OutputFilesCreated),
            pass_through_headers_dropped: read(Counter::PassThroughHeadersDropped),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::metrics::{Counter, WorkerMetrics, WorkerMetricsSnapshot};

    #[test]
    fn counters_add_up_in_the_snapshot() {
        let metrics = WorkerMetrics::default();
        metrics.add(Counter::BatchesClaimed, 2);
        metrics.add(Counter::ResultsRecorded, 5);
        metrics.add(Counter::ResultsRecorded, 1);
        metrics.set_active(3);
        assert_eq!(
            metrics.snapshot(),
            WorkerMetricsSnapshot {
                batches_claimed: 2,
                results_recorded: 6,
                active_batches: 3,
                ..WorkerMetricsSnapshot::default()
            }
        );
    }
}
