//! The API server metric families of the standalone `batch-gateway` binary,
//! with the same names, label names and label values, recorded through the
//! `metrics` facade into the recorder the praxis process installs and serves
//! on its admin `metrics_address`. Nothing here installs a recorder.

use std::time::Instant;

use batch_gateway_core::{
    api::metrics::{
        DEFAULT_TENANT_REQUESTS_TOTAL, DEFAULT_TENANT_REQUESTS_TOTAL_HELP,
        FILE_DOWNLOAD_BYTES_TOTAL, FILE_DOWNLOAD_BYTES_TOTAL_HELP, FILE_STORAGE_OPERATIONS_TOTAL,
        FILE_STORAGE_OPERATIONS_TOTAL_HELP, FILE_UPLOAD_BYTES_TOTAL, FILE_UPLOAD_BYTES_TOTAL_HELP,
        HTTP_REQUEST_DURATION_SECONDS, HTTP_REQUEST_DURATION_SECONDS_HELP, HTTP_REQUESTS_IN_FLIGHT,
        HTTP_REQUESTS_IN_FLIGHT_HELP, HTTP_REQUESTS_TOTAL, HTTP_REQUESTS_TOTAL_HELP,
    },
    files::store::observed::{StoreComponent, StoreObserver, StoreOperation, StoreStatus},
};
use metrics::{
    Gauge, counter, describe_counter, describe_gauge, describe_histogram, gauge, histogram,
};

/// Register the help text of every family with the installed recorder and
/// create the counters without labels at zero, as the standalone binary
/// exports them.
pub(crate) fn register() {
    describe_counter!(HTTP_REQUESTS_TOTAL, HTTP_REQUESTS_TOTAL_HELP);
    describe_histogram!(
        HTTP_REQUEST_DURATION_SECONDS,
        HTTP_REQUEST_DURATION_SECONDS_HELP
    );
    describe_gauge!(HTTP_REQUESTS_IN_FLIGHT, HTTP_REQUESTS_IN_FLIGHT_HELP);
    describe_counter!(
        FILE_STORAGE_OPERATIONS_TOTAL,
        FILE_STORAGE_OPERATIONS_TOTAL_HELP
    );
    describe_counter!(FILE_UPLOAD_BYTES_TOTAL, FILE_UPLOAD_BYTES_TOTAL_HELP);
    describe_counter!(FILE_DOWNLOAD_BYTES_TOTAL, FILE_DOWNLOAD_BYTES_TOTAL_HELP);
    describe_counter!(
        DEFAULT_TENANT_REQUESTS_TOTAL,
        DEFAULT_TENANT_REQUESTS_TOTAL_HELP
    );
    for name in [
        FILE_UPLOAD_BYTES_TOTAL,
        FILE_DOWNLOAD_BYTES_TOTAL,
        DEFAULT_TENANT_REQUESTS_TOTAL,
    ] {
        counter!(name).increment(0);
    }
}

/// An HTTP request in progress. Dropping it decrements the in-flight gauge
/// and, once a status is set, counts the request and records its duration.
pub(crate) struct RequestGuard {
    /// Method label.
    method: &'static str,
    /// Path label: the route template.
    path: &'static str,
    /// Response status, once known.
    status: Option<u16>,
    /// When the request started.
    started: Instant,
    /// The in-flight series of the request.
    in_flight: Gauge,
}

impl RequestGuard {
    /// Count a request to the route template `path` as started.
    pub(crate) fn start(method: &'static str, path: &'static str) -> Self {
        let in_flight = gauge!(HTTP_REQUESTS_IN_FLIGHT, "method" => method, "path" => path);
        in_flight.increment(1.0);
        Self {
            method,
            path,
            status: None,
            started: Instant::now(),
            in_flight,
        }
    }

    /// Set the response status.
    pub(crate) const fn respond(&mut self, status: u16) {
        self.status = Some(status);
    }
}

impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.in_flight.decrement(1.0);
        let Some(status) = self.status else {
            return;
        };
        let status = status_label(status);
        counter!(
            HTTP_REQUESTS_TOTAL,
            "method" => self.method,
            "path" => self.path,
            "status" => status.clone(),
        )
        .increment(1);
        histogram!(
            HTTP_REQUEST_DURATION_SECONDS,
            "method" => self.method,
            "path" => self.path,
            "status" => status,
        )
        .record(self.started.elapsed().as_secs_f64());
    }
}

/// Static status code label for common HTTP statuses, avoiding heap allocation on the hot path.
fn status_label(status: u16) -> std::borrow::Cow<'static, str> {
    use std::borrow::Cow;
    match status {
        200 => Cow::Borrowed("200"),
        201 => Cow::Borrowed("201"),
        202 => Cow::Borrowed("202"),
        204 => Cow::Borrowed("204"),
        400 => Cow::Borrowed("400"),
        401 => Cow::Borrowed("401"),
        403 => Cow::Borrowed("403"),
        404 => Cow::Borrowed("404"),
        405 => Cow::Borrowed("405"),
        408 => Cow::Borrowed("408"),
        409 => Cow::Borrowed("409"),
        413 => Cow::Borrowed("413"),
        415 => Cow::Borrowed("415"),
        422 => Cow::Borrowed("422"),
        429 => Cow::Borrowed("429"),
        500 => Cow::Borrowed("500"),
        502 => Cow::Borrowed("502"),
        503 => Cow::Borrowed("503"),
        504 => Cow::Borrowed("504"),
        _ => Cow::Owned(status.to_string()),
    }
}

/// Records byte store operations in `file_storage_operations_total`
/// through the `metrics` facade.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct FacadeStoreObserver;

impl StoreObserver for FacadeStoreObserver {
    fn file_storage(
        &self,
        operation: StoreOperation,
        component: StoreComponent,
        status: StoreStatus,
    ) {
        counter!(
            FILE_STORAGE_OPERATIONS_TOTAL,
            "operation" => operation.as_str(),
            "component" => component.as_str(),
            "status" => status.as_str(),
        )
        .increment(1);
    }
}

/// Count received upload bytes.
pub(crate) fn uploaded(bytes: usize) {
    counter!(FILE_UPLOAD_BYTES_TOTAL).increment(u64::try_from(bytes).unwrap_or(u64::MAX));
}

/// Count sent download bytes.
pub(crate) fn downloaded(bytes: usize) {
    counter!(FILE_DOWNLOAD_BYTES_TOTAL).increment(u64::try_from(bytes).unwrap_or(u64::MAX));
}

/// Count a request served as the default tenant.
pub(crate) fn default_tenant_request() {
    counter!(DEFAULT_TENANT_REQUESTS_TOTAL).increment(1);
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use batch_gateway_core::{
        api::{
            response::{ApiBody, ApiResponse},
            routes::{HttpMethod, method_label},
        },
        files::{
            service::FileServiceError,
            store::{
                FileStore,
                object_store_adapter::ObjectStoreFileStore,
                observed::{
                    ObservedFileStore, StoreComponent, StoreObserver as _, StoreOperation,
                    StoreStatus,
                },
            },
        },
    };
    use bytes::Bytes;
    use futures::{StreamExt as _, executor::block_on, stream};
    use http::Method;
    use metrics_util::{
        MetricKind,
        debugging::{DebugValue, DebuggingRecorder, Snapshotter},
    };
    use praxis_filter::{FilterAction, StreamingResponseBody};

    use crate::{
        instrumentation::{FacadeStoreObserver, RequestGuard, default_tenant_request, register},
        response::terminal,
        upload::BufferedForm,
    };

    type Labels = BTreeMap<String, String>;
    type Series = (MetricKind, String, Labels);

    /// The values recorded so far. Debugging snapshots drain counters and
    /// gauges, so each read adds them to running totals.
    struct Recorded {
        snapshotter: Snapshotter,
        totals: BTreeMap<Series, f64>,
        observations: BTreeMap<Series, Vec<f64>>,
        descriptions: BTreeMap<String, String>,
    }

    impl Recorded {
        fn new(recorder: &DebuggingRecorder) -> Self {
            Self {
                snapshotter: recorder.snapshotter(),
                totals: BTreeMap::new(),
                observations: BTreeMap::new(),
                descriptions: BTreeMap::new(),
            }
        }

        fn read(&mut self) -> &mut Self {
            for (key, _unit, description, value) in self.snapshotter.snapshot().into_vec() {
                let labels = key
                    .key()
                    .labels()
                    .map(|label| (label.key().to_owned(), label.value().to_owned()))
                    .collect();
                let name = key.key().name().to_owned();
                if let Some(description) = description {
                    self.descriptions
                        .insert(name.clone(), description.to_string());
                }
                let series = (key.kind(), name, labels);
                match value {
                    DebugValue::Counter(value) => {
                        *self.totals.entry(series).or_default() += value as f64;
                    }
                    DebugValue::Gauge(value) => {
                        *self.totals.entry(series).or_default() += value.into_inner();
                    }
                    DebugValue::Histogram(values) => self
                        .observations
                        .entry(series)
                        .or_default()
                        .extend(values.into_iter().map(|value| value.into_inner())),
                }
            }
            self
        }

        fn family(&self, kind: MetricKind, name: &str) -> BTreeMap<Labels, f64> {
            self.totals
                .iter()
                .filter(|((series_kind, series_name, _labels), _value)| {
                    *series_kind == kind && series_name == name
                })
                .map(|((_kind, _name, labels), value)| (labels.clone(), *value))
                .collect()
        }

        fn counters(&self, name: &str) -> BTreeMap<Labels, f64> {
            self.family(MetricKind::Counter, name)
        }

        fn in_flight(&self) -> BTreeMap<Labels, f64> {
            self.family(MetricKind::Gauge, "http_requests_in_flight")
        }

        fn durations(&self) -> BTreeMap<Labels, usize> {
            self.observations
                .iter()
                .filter(|((kind, name, _labels), _values)| {
                    *kind == MetricKind::Histogram && name == "http_request_duration_seconds"
                })
                .map(|((_kind, _name, labels), values)| {
                    assert!(values.iter().all(|value| *value >= 0.0), "{values:?}");
                    (labels.clone(), values.len())
                })
                .collect()
        }
    }

    fn labels(pairs: &[(&str, &str)]) -> Labels {
        pairs
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect()
    }

    fn request(method: &str, path: &str, status: &str) -> Labels {
        labels(&[("method", method), ("path", path), ("status", status)])
    }

    fn route(method: &str, path: &str) -> Labels {
        labels(&[("method", method), ("path", path)])
    }

    fn store(operation: &str, status: &str) -> Labels {
        labels(&[
            ("operation", operation),
            ("component", "apiserver"),
            ("status", status),
        ])
    }

    fn download(chunks: Vec<Result<Bytes, FileServiceError>>) -> ApiResponse {
        ApiResponse {
            status: 200,
            headers: Vec::new(),
            body: ApiBody::File(Box::pin(stream::iter(chunks))),
        }
    }

    fn streaming(action: FilterAction) -> Box<dyn StreamingResponseBody> {
        match action {
            FilterAction::StreamingTerminalResponse(response) => response.body,
            _ => panic!("expected a streaming response"),
        }
    }

    #[test]
    fn methods_outside_the_standard_set_share_one_label() {
        for (method, label) in [
            (Method::GET, "GET"),
            (Method::POST, "POST"),
            (Method::PUT, "PUT"),
            (Method::DELETE, "DELETE"),
            (Method::PATCH, "PATCH"),
            (Method::HEAD, "HEAD"),
            (Method::OPTIONS, "OPTIONS"),
            (Method::TRACE, "OTHER"),
            (Method::CONNECT, "OTHER"),
            (Method::from_bytes(b"PURGE").unwrap(), "OTHER"),
        ] {
            assert_eq!(method_label(method.as_str()), label, "{method}");
        }
    }

    #[test]
    fn answered_requests_are_counted_with_their_route_and_status() {
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        metrics::with_local_recorder(&recorder, || {
            let listed = RequestGuard::start("GET", "/v1/batches");
            assert_eq!(
                recorded.read().in_flight(),
                BTreeMap::from([(route("GET", "/v1/batches"), 1.0)])
            );
            assert!(recorded.counters("http_requests_total").is_empty());
            let action = terminal(ApiResponse::json(200, &[0_u8; 0]), None, listed);
            assert!(matches!(action, FilterAction::TerminalResponse(_)));

            let wrong_method = RequestGuard::start("PUT", "/v1/files");
            let action = terminal(
                ApiResponse::method_not_allowed(
                    "PUT",
                    "/v1/files",
                    &[HttpMethod::Get, HttpMethod::Post],
                ),
                Some("req-1"),
                wrong_method,
            );
            assert!(matches!(action, FilterAction::TerminalResponse(_)));

            let out_of_range = RequestGuard::start("DELETE", "/v1/files/{file_id}");
            let action = terminal(
                ApiResponse {
                    status: 99,
                    headers: Vec::new(),
                    body: ApiBody::Json(b"{}".to_vec()),
                },
                None,
                out_of_range,
            );
            assert!(matches!(action, FilterAction::TerminalResponse(_)));

            let expected = BTreeMap::from([
                (request("GET", "/v1/batches", "200"), 1.0),
                (request("PUT", "/v1/files", "405"), 1.0),
                (request("DELETE", "/v1/files/{file_id}", "500"), 1.0),
            ]);
            recorded.read();
            assert_eq!(recorded.counters("http_requests_total"), expected);
            assert_eq!(
                recorded.durations(),
                expected.keys().map(|labels| (labels.clone(), 1)).collect()
            );
            assert_eq!(
                recorded.in_flight(),
                BTreeMap::from([
                    (route("GET", "/v1/batches"), 0.0),
                    (route("PUT", "/v1/files"), 0.0),
                    (route("DELETE", "/v1/files/{file_id}"), 0.0),
                ])
            );
        });
    }

    #[test]
    fn requests_never_answered_leave_flight_uncounted() {
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        metrics::with_local_recorder(&recorder, || {
            let rejected = RequestGuard::start("POST", "/v1/files");
            assert_eq!(
                recorded.read().in_flight(),
                BTreeMap::from([(route("POST", "/v1/files"), 1.0)])
            );
            drop(rejected);
            recorded.read();
            assert_eq!(
                recorded.in_flight(),
                BTreeMap::from([(route("POST", "/v1/files"), 0.0)])
            );
            assert!(recorded.counters("http_requests_total").is_empty());
            assert!(recorded.durations().is_empty());
        });
    }

    #[test]
    fn downloads_finish_when_they_end_are_cancelled_fail_or_are_dropped() {
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        let path = "/v1/files/{file_id}/content";
        let ok = |bytes: &'static [u8]| Ok::<_, FileServiceError>(Bytes::from_static(bytes));
        let answered = |recorded: &mut Recorded, count: f64, in_flight: f64| {
            recorded.read();
            assert_eq!(
                recorded.counters("http_requests_total"),
                BTreeMap::from([(request("GET", path, "200"), count)])
            );
            assert_eq!(
                recorded.in_flight(),
                BTreeMap::from([(route("GET", path), in_flight)])
            );
        };
        metrics::with_local_recorder(&recorder, || {
            block_on(async {
                let mut ended = streaming(terminal(
                    download(vec![ok(b"ab"), ok(b""), ok(b"c")]),
                    None,
                    RequestGuard::start("GET", path),
                ));
                assert_eq!(ended.next_chunk().await.unwrap().unwrap(), "ab");
                assert_eq!(ended.next_chunk().await.unwrap().unwrap(), "c");
                recorded.read();
                assert_eq!(
                    recorded.in_flight(),
                    BTreeMap::from([(route("GET", path), 1.0)]),
                    "the request is in flight until its body ends"
                );
                assert!(recorded.counters("http_requests_total").is_empty());
                assert!(ended.next_chunk().await.unwrap().is_none());
                answered(&mut recorded, 1.0, 0.0);
                assert!(ended.next_chunk().await.unwrap().is_none());

                let mut cancelled = streaming(terminal(
                    download(vec![ok(b"xyz"), ok(b"never")]),
                    None,
                    RequestGuard::start("GET", path),
                ));
                assert_eq!(cancelled.next_chunk().await.unwrap().unwrap(), "xyz");
                cancelled.cancel().await;
                answered(&mut recorded, 2.0, 0.0);
                cancelled.cancel().await;

                let mut failed = streaming(terminal(
                    download(vec![
                        ok(b"q"),
                        Err(FileServiceError::NotFound),
                        ok(b"never"),
                    ]),
                    None,
                    RequestGuard::start("GET", path),
                ));
                assert_eq!(failed.next_chunk().await.unwrap().unwrap(), "q");
                assert!(failed.next_chunk().await.is_err());
                answered(&mut recorded, 3.0, 0.0);

                let mut suppressed = streaming(terminal(
                    download(vec![ok(b"never")]),
                    None,
                    RequestGuard::start("GET", path),
                ));
                suppressed.suppress().await.unwrap();
                answered(&mut recorded, 4.0, 0.0);

                let mut dropped = streaming(terminal(
                    download(vec![ok(b"12345"), ok(b"never")]),
                    None,
                    RequestGuard::start("GET", path),
                ));
                assert_eq!(dropped.next_chunk().await.unwrap().unwrap(), "12345");
                answered(&mut recorded, 4.0, 1.0);
                drop(dropped);
                answered(&mut recorded, 5.0, 0.0);
                drop((ended, cancelled, failed, suppressed));
            });
            recorded.read();
            assert_eq!(
                recorded.counters("http_requests_total"),
                BTreeMap::from([(request("GET", path, "200"), 5.0)])
            );
            assert_eq!(
                recorded.durations(),
                BTreeMap::from([(request("GET", path, "200"), 5)])
            );
            assert_eq!(
                recorded.in_flight(),
                BTreeMap::from([(route("GET", path), 0.0)])
            );
            assert_eq!(
                recorded.counters("batch_gateway_file_download_bytes_total"),
                BTreeMap::from([(Labels::new(), 3.0 + 3.0 + 1.0 + 5.0)]),
                "only chunks handed to praxis count"
            );
        });
    }

    #[test]
    fn only_file_part_bytes_count_as_uploaded() {
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        let body = "--XyZ\r\n\
            Content-Disposition: form-data; name=\"purpose\"\r\n\r\n\
            batch\r\n\
            --XyZ\r\n\
            Content-Disposition: form-data; name=\"file\"; filename=\"in.jsonl\"\r\n\r\n\
            {\"a\":1}\n\r\n\
            --XyZ--\r\n";
        metrics::with_local_recorder(&recorder, || {
            block_on(async {
                use batch_gateway_core::api::upload::{FormPart as _, FormSource as _};
                let mut form =
                    BufferedForm::new(Some("multipart/form-data; boundary=XyZ"), Bytes::from(body))
                        .unwrap();
                while let Some(mut part) = form.next_part().await.unwrap() {
                    while part.chunk().await.unwrap().is_some() {}
                }
            });
            recorded.read();
            assert_eq!(
                recorded.counters("batch_gateway_file_upload_bytes_total"),
                BTreeMap::from([(Labels::new(), 8.0)])
            );
        });
    }

    #[test]
    fn registration_describes_every_family_and_zeroes_the_plain_counters() {
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        metrics::with_local_recorder(&recorder, || {
            register();
            default_tenant_request();
            default_tenant_request();
            recorded.read();
            for (family, value) in [
                ("batch_gateway_file_upload_bytes_total", 0.0),
                ("batch_gateway_file_download_bytes_total", 0.0),
                ("batch_gateway_default_tenant_requests_total", 2.0),
            ] {
                assert_eq!(
                    recorded.counters(family),
                    BTreeMap::from([(Labels::new(), value)]),
                    "{family}"
                );
            }
            RequestGuard::start("GET", "/v1/files").respond(200);
            FacadeStoreObserver.file_storage(
                StoreOperation::Delete,
                StoreComponent::Apiserver,
                StoreStatus::Success,
            );
            recorded.read();
            assert_eq!(
                recorded.descriptions,
                BTreeMap::from(
                    [
                        (
                            "http_requests_total",
                            "Total number of HTTP requests to the api server"
                        ),
                        (
                            "http_request_duration_seconds",
                            "HTTP request duration in seconds for the api server"
                        ),
                        (
                            "http_requests_in_flight",
                            "Current number of HTTP requests being processed by the api server"
                        ),
                        (
                            "file_storage_operations_total",
                            "Total number of file storage operations by outcome"
                        ),
                        (
                            "batch_gateway_file_upload_bytes_total",
                            "File bytes received in uploads."
                        ),
                        (
                            "batch_gateway_file_download_bytes_total",
                            "File bytes sent in downloads."
                        ),
                        (
                            "batch_gateway_default_tenant_requests_total",
                            "Requests without the tenant header served as the default tenant."
                        ),
                    ]
                    .map(|(name, help)| (name.to_owned(), help.to_owned()))
                )
            );
        });
    }

    #[test]
    fn store_operations_carry_the_apiserver_component_and_outcome() {
        let dir = std::env::temp_dir().join(format!(
            "praxis-batch-filters-store-{}-{:?}",
            std::process::id(),
            std::thread::current().id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        let local =
            ObjectStoreFileStore::local(&dir, std::time::Duration::from_secs(3600)).unwrap();
        let observed =
            ObservedFileStore::new(local, FacadeStoreObserver, StoreComponent::Apiserver);
        let recorder = DebuggingRecorder::new();
        let mut recorded = Recorded::new(&recorder);
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let mut writer = observed.begin_write("objects/one", 16).await.unwrap();
                writer
                    .write_chunk(Bytes::from_static(b"hello"))
                    .await
                    .unwrap();
                assert_eq!(writer.finish().await.unwrap(), 5);

                let mut content = observed.read("objects/one").await.unwrap();
                let mut read = Vec::new();
                while let Some(chunk) = content.next().await {
                    read.extend_from_slice(&chunk.unwrap());
                }
                assert_eq!(read, b"hello");
                observed.delete("objects/one").await.unwrap();

                assert!(observed.read("objects/one").await.is_err(), "missing");
                assert!(observed.begin_write("/bad//key", 16).await.is_err());
                let mut over = observed.begin_write("objects/two", 2).await.unwrap();
                assert!(over.write_chunk(Bytes::from_static(b"abc")).await.is_err());
                over.abort().await.unwrap();
                let aborted = observed.begin_write("objects/three", 16).await.unwrap();
                aborted.abort().await.unwrap();
            });
            recorded.read();
            assert_eq!(
                recorded.counters("file_storage_operations_total"),
                BTreeMap::from([
                    (store("store", "success"), 1.0),
                    (store("retrieve", "success"), 1.0),
                    (store("delete", "success"), 1.0),
                ]),
                "permanent failures and aborts are not counted"
            );

            std::fs::write(dir.join("blocker"), b"").unwrap();
            let failed = runtime.block_on(async {
                let mut writer = observed.begin_write("blocker/child", 16).await?;
                writer.write_chunk(Bytes::from_static(b"x")).await?;
                writer.finish().await
            });
            assert!(failed.is_err(), "{failed:?}");
            recorded.read();
            assert_eq!(
                recorded.counters("file_storage_operations_total")[&store("store", "exhausted")],
                1.0,
                "a write whose parent is a file fails for any user and counts as exhausted"
            );
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
