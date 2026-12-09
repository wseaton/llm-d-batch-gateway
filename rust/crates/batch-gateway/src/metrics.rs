//! Prometheus metrics of the process, in one registry passed to every role.

use std::{collections::HashMap, sync::Arc, time::Duration};

use batch_gateway_worker::metrics::{WorkerMetrics, WorkerMetricsSnapshot};
use prometheus::{
    Encoder as _, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGaugeVec, Opts,
    Registry, TextEncoder,
    core::{Collector, Desc},
    proto::{self, MetricFamily, MetricType},
};

/// Route label of requests outside the route table.
pub const UNMATCHED_ROUTE: &str = "unmatched";

/// Every metric family of the process.
#[derive(Clone, Debug)]
pub struct Metrics {
    /// Registry the families are registered in.
    registry: Registry,
    /// Completed HTTP requests by method, route and status.
    http_requests: IntCounterVec,
    /// HTTP request duration until the response head, by method, route and
    /// status.
    http_duration: HistogramVec,
    /// HTTP requests in progress by method and route.
    http_in_flight: IntGaugeVec,
    /// File bytes received in uploads.
    upload_bytes: IntCounter,
    /// File bytes sent in downloads.
    download_bytes: IntCounter,
    /// Requests whose owner is the configured default tenant.
    default_tenant_requests: IntCounter,
    /// Garbage collection passes by sweep and result.
    gc_runs: IntCounterVec,
    /// Items handled by garbage collection, by sweep and outcome.
    gc_items: IntCounterVec,
}

/// A metric family could not be created or registered.
#[derive(Debug, thiserror::Error)]
#[error("register metrics")]
pub struct MetricsError(#[source] prometheus::Error);

/// Encoding the exposition failed.
#[derive(Debug, thiserror::Error)]
#[error("encode metrics")]
pub struct EncodeError(#[source] prometheus::Error);

impl Metrics {
    /// Create and register every family in a new registry.
    ///
    /// # Errors
    ///
    /// Returns [`MetricsError`] if a family is invalid or registered twice.
    pub fn new() -> Result<Self, MetricsError> {
        let registry = Registry::new();
        let http_requests = IntCounterVec::new(
            Opts::new("http_requests_total", "Completed HTTP requests."),
            &["method", "route", "status"],
        )
        .map_err(MetricsError)?;
        let http_duration = HistogramVec::new(
            HistogramOpts::new(
                "http_request_duration_seconds",
                "Time from request to response head.",
            ),
            &["method", "route", "status"],
        )
        .map_err(MetricsError)?;
        let http_in_flight = IntGaugeVec::new(
            Opts::new("http_requests_in_flight", "HTTP requests in progress."),
            &["method", "route"],
        )
        .map_err(MetricsError)?;
        let upload_bytes = IntCounter::new(
            "batch_gateway_file_upload_bytes_total",
            "File bytes received in uploads.",
        )
        .map_err(MetricsError)?;
        let download_bytes = IntCounter::new(
            "batch_gateway_file_download_bytes_total",
            "File bytes sent in downloads.",
        )
        .map_err(MetricsError)?;
        let default_tenant_requests = IntCounter::new(
            "batch_gateway_default_tenant_requests_total",
            "Requests without the tenant header served as the default tenant.",
        )
        .map_err(MetricsError)?;
        let gc_runs = IntCounterVec::new(
            Opts::new("batch_gateway_gc_runs_total", "Garbage collection passes."),
            &["sweep", "result"],
        )
        .map_err(MetricsError)?;
        let gc_items = IntCounterVec::new(
            Opts::new(
                "batch_gateway_gc_items_total",
                "Items handled by garbage collection.",
            ),
            &["sweep", "outcome"],
        )
        .map_err(MetricsError)?;
        for collector in [
            Box::new(http_requests.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(http_duration.clone()),
            Box::new(http_in_flight.clone()),
            Box::new(upload_bytes.clone()),
            Box::new(download_bytes.clone()),
            Box::new(default_tenant_requests.clone()),
            Box::new(gc_runs.clone()),
            Box::new(gc_items.clone()),
        ] {
            registry.register(collector).map_err(MetricsError)?;
        }
        Ok(Self {
            registry,
            http_requests,
            http_duration,
            http_in_flight,
            upload_bytes,
            download_bytes,
            default_tenant_requests,
            gc_runs,
            gc_items,
        })
    }

    /// Count a request as started; the returned guard counts it as finished
    /// when dropped.
    #[must_use]
    pub fn request_started(&self, method: &str, route: &str) -> InFlight {
        let gauge = self.http_in_flight.with_label_values(&[method, route]);
        gauge.inc();
        InFlight(gauge)
    }

    /// Record a completed request.
    pub fn request_finished(&self, method: &str, route: &str, status: u16, elapsed: Duration) {
        let status = status.to_string();
        let labels = [method, route, status.as_str()];
        self.http_requests.with_label_values(&labels).inc();
        self.http_duration
            .with_label_values(&labels)
            .observe(elapsed.as_secs_f64());
    }

    /// Count received upload bytes.
    pub fn uploaded(&self, bytes: usize) {
        self.upload_bytes
            .inc_by(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Count sent download bytes.
    pub fn downloaded(&self, bytes: usize) {
        self.download_bytes
            .inc_by(u64::try_from(bytes).unwrap_or(u64::MAX));
    }

    /// Count a request served as the default tenant.
    pub fn default_tenant_request(&self) {
        self.default_tenant_requests.inc();
    }

    /// Record a successful garbage collection pass and the items it
    /// handled, as `(outcome, count)` pairs.
    pub fn gc_succeeded(&self, sweep: &str, items: &[(&'static str, u64)]) {
        self.gc_runs.with_label_values(&[sweep, "ok"]).inc();
        for (outcome, count) in items {
            self.gc_items
                .with_label_values(&[sweep, outcome])
                .inc_by(*count);
        }
    }

    /// Expose the counters of a batch worker, read at every scrape.
    ///
    /// # Errors
    ///
    /// Returns [`MetricsError`] if the worker families are invalid or
    /// already registered.
    pub fn register_worker(&self, worker: Arc<WorkerMetrics>) -> Result<(), MetricsError> {
        let collector = WorkerCollector::new(worker).map_err(MetricsError)?;
        self.registry
            .register(Box::new(collector))
            .map_err(MetricsError)
    }

    /// Record a failed garbage collection pass.
    pub fn gc_failed(&self, sweep: &str) {
        self.gc_runs.with_label_values(&[sweep, "error"]).inc();
    }

    /// The Prometheus text exposition of every family.
    ///
    /// # Errors
    ///
    /// Returns [`EncodeError`] if encoding fails.
    pub fn encode(&self) -> Result<Vec<u8>, EncodeError> {
        let mut buffer = Vec::new();
        TextEncoder::new()
            .encode(&self.registry.gather(), &mut buffer)
            .map_err(EncodeError)?;
        Ok(buffer)
    }
}

/// Reads one value of a worker snapshot.
type SnapshotValue = fn(&WorkerMetricsSnapshot) -> u64;

/// The worker families: name, help, type and value.
const WORKER_SERIES: [(&str, &str, MetricType, SnapshotValue); 19] = [
    (
        "batch_gateway_worker_batches_claimed_total",
        "Batches claimed by the worker.",
        MetricType::COUNTER,
        |s| s.batches_claimed,
    ),
    (
        "batch_gateway_worker_batches_completed_total",
        "Batches the worker moved to completed.",
        MetricType::COUNTER,
        |s| s.batches_completed,
    ),
    (
        "batch_gateway_worker_batches_failed_total",
        "Batches the worker moved to failed.",
        MetricType::COUNTER,
        |s| s.batches_failed,
    ),
    (
        "batch_gateway_worker_batches_expired_total",
        "Batches the worker moved to expired.",
        MetricType::COUNTER,
        |s| s.batches_expired,
    ),
    (
        "batch_gateway_worker_batches_cancelled_total",
        "Batches the worker moved to cancelled.",
        MetricType::COUNTER,
        |s| s.batches_cancelled,
    ),
    (
        "batch_gateway_worker_leases_lost_total",
        "Batches whose ownership was lost to another worker.",
        MetricType::COUNTER,
        |s| s.leases_lost,
    ),
    (
        "batch_gateway_worker_active_batches",
        "Batches being processed.",
        MetricType::GAUGE,
        |s| s.active_batches,
    ),
    (
        "batch_gateway_worker_lines_ingested_total",
        "Input lines recorded in the ledger.",
        MetricType::COUNTER,
        |s| s.lines_ingested,
    ),
    (
        "batch_gateway_worker_requests_enqueued_total",
        "Requests the llm-d-async transport confirmed.",
        MetricType::COUNTER,
        |s| s.requests_enqueued,
    ),
    (
        "batch_gateway_worker_submits_unknown_total",
        "Submissions with an unknown outcome, retried with the same token.",
        MetricType::COUNTER,
        |s| s.submits_unknown,
    ),
    (
        "batch_gateway_worker_submits_rejected_total",
        "Submissions the llm-d-async transport rejected.",
        MetricType::COUNTER,
        |s| s.submits_rejected,
    ),
    (
        "batch_gateway_worker_lines_failed_unrouted_total",
        "Lines failed because their model has no route.",
        MetricType::COUNTER,
        |s| s.lines_failed_unrouted,
    ),
    (
        "batch_gateway_worker_results_received_total",
        "Results leased from the result route.",
        MetricType::COUNTER,
        |s| s.results_received,
    ),
    (
        "batch_gateway_worker_results_recorded_total",
        "Results recorded in the ledger.",
        MetricType::COUNTER,
        |s| s.results_recorded,
    ),
    (
        "batch_gateway_worker_results_discarded_total",
        "Results acknowledged without being recorded.",
        MetricType::COUNTER,
        |s| s.results_discarded,
    ),
    (
        "batch_gateway_worker_results_unparsable_total",
        "Results that did not parse.",
        MetricType::COUNTER,
        |s| s.results_unparsable,
    ),
    (
        "batch_gateway_worker_bodies_spilled_total",
        "Response bodies written to the byte store.",
        MetricType::COUNTER,
        |s| s.bodies_spilled,
    ),
    (
        "batch_gateway_worker_output_files_created_total",
        "Output and error files created.",
        MetricType::COUNTER,
        |s| s.output_files_created,
    ),
    (
        "batch_gateway_worker_pass_through_headers_dropped_total",
        "Opened pass-through headers dropped before dispatch.",
        MetricType::COUNTER,
        |s| s.pass_through_headers_dropped,
    ),
];

/// Exposes a worker's counters, reading one snapshot per scrape.
struct WorkerCollector {
    /// The worker's counters.
    worker: Arc<WorkerMetrics>,
    /// One description per family of [`WORKER_SERIES`], in order.
    descs: Vec<Desc>,
}

impl WorkerCollector {
    /// A collector over `worker`.
    fn new(worker: Arc<WorkerMetrics>) -> Result<Self, prometheus::Error> {
        let descs = WORKER_SERIES
            .iter()
            .map(|(name, help, _, _)| {
                Desc::new(
                    (*name).to_owned(),
                    (*help).to_owned(),
                    Vec::new(),
                    HashMap::new(),
                )
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { worker, descs })
    }
}

impl Collector for WorkerCollector {
    fn desc(&self) -> Vec<&Desc> {
        self.descs.iter().collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let snapshot = self.worker.snapshot();
        WORKER_SERIES
            .iter()
            .map(|(name, help, kind, value)| {
                let value = value(&snapshot) as f64;
                let mut metric = proto::Metric::default();
                if *kind == MetricType::GAUGE {
                    let mut gauge = proto::Gauge::default();
                    gauge.set_value(value);
                    metric.set_gauge(gauge);
                } else {
                    let mut counter = proto::Counter::default();
                    counter.set_value(value);
                    metric.set_counter(counter);
                }
                let mut family = MetricFamily::default();
                family.set_name((*name).to_owned());
                family.set_help((*help).to_owned());
                family.set_field_type(*kind);
                family.set_metric(vec![metric]);
                family
            })
            .collect()
    }
}

/// An in-flight request; decrements the gauge when dropped, including when
/// the request future is cancelled.
#[derive(Debug)]
pub struct InFlight(prometheus::IntGauge);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.dec();
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::metrics::Metrics;

    fn exposition(metrics: &Metrics) -> String {
        String::from_utf8(metrics.encode().unwrap()).unwrap()
    }

    #[test]
    fn requests_are_counted_with_labels() {
        let metrics = Metrics::new().unwrap();
        let guard = metrics.request_started("GET", "/v1/files");
        assert!(
            exposition(&metrics)
                .contains("http_requests_in_flight{method=\"GET\",route=\"/v1/files\"} 1")
        );
        metrics.request_finished("GET", "/v1/files", 200, Duration::from_millis(3));
        drop(guard);
        let text = exposition(&metrics);
        assert!(text.contains("http_requests_in_flight{method=\"GET\",route=\"/v1/files\"} 0"));
        assert!(
            text.contains(
                "http_requests_total{method=\"GET\",route=\"/v1/files\",status=\"200\"} 1"
            )
        );
        assert!(text.contains(
            "http_request_duration_seconds_count{method=\"GET\",route=\"/v1/files\",status=\"200\"} 1"
        ));
    }

    #[test]
    fn worker_counters_are_read_at_scrape_time() {
        let metrics = Metrics::new().unwrap();
        let worker = std::sync::Arc::new(batch_gateway_worker::metrics::WorkerMetrics::default());
        metrics
            .register_worker(std::sync::Arc::clone(&worker))
            .unwrap();
        let text = exposition(&metrics);
        assert!(text.contains("# TYPE batch_gateway_worker_batches_claimed_total counter"));
        assert!(text.contains("batch_gateway_worker_batches_claimed_total 0"));
        assert!(text.contains("# TYPE batch_gateway_worker_active_batches gauge"));
        assert!(text.contains("batch_gateway_worker_output_files_created_total 0"));
        assert_eq!(
            text.matches("# TYPE batch_gateway_worker_").count(),
            crate::metrics::WORKER_SERIES.len()
        );
        assert!(metrics.register_worker(worker).is_err());
    }

    #[test]
    fn file_and_gc_counters() {
        let metrics = Metrics::new().unwrap();
        metrics.uploaded(10);
        metrics.downloaded(4);
        metrics.default_tenant_request();
        metrics.gc_succeeded("files", &[("purged", 2), ("expired", 0)]);
        metrics.gc_failed("files");
        let text = exposition(&metrics);
        assert!(text.contains("batch_gateway_file_upload_bytes_total 10"));
        assert!(text.contains("batch_gateway_file_download_bytes_total 4"));
        assert!(text.contains("batch_gateway_default_tenant_requests_total 1"));
        assert!(text.contains("batch_gateway_gc_runs_total{result=\"ok\",sweep=\"files\"} 1"));
        assert!(text.contains("batch_gateway_gc_runs_total{result=\"error\",sweep=\"files\"} 1"));
        assert!(
            text.contains("batch_gateway_gc_items_total{outcome=\"purged\",sweep=\"files\"} 2")
        );
    }
}
