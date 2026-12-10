//! Shared Prometheus metric family names and help descriptions exported by
//! both the standalone `batch-gateway` binary and the embedded
//! `praxis-batch-filters` crate.

/// Completed HTTP requests by method, path and status.
pub const HTTP_REQUESTS_TOTAL: &str = "http_requests_total";
/// Help text for [`HTTP_REQUESTS_TOTAL`].
pub const HTTP_REQUESTS_TOTAL_HELP: &str = "Total number of HTTP requests to the api server";

/// HTTP request duration in seconds by method, path and status.
pub const HTTP_REQUEST_DURATION_SECONDS: &str = "http_request_duration_seconds";
/// Help text for [`HTTP_REQUEST_DURATION_SECONDS`].
pub const HTTP_REQUEST_DURATION_SECONDS_HELP: &str =
    "HTTP request duration in seconds for the api server";

/// HTTP requests in progress by method and path.
pub const HTTP_REQUESTS_IN_FLIGHT: &str = "http_requests_in_flight";
/// Help text for [`HTTP_REQUESTS_IN_FLIGHT`].
pub const HTTP_REQUESTS_IN_FLIGHT_HELP: &str =
    "Current number of HTTP requests being processed by the api server";

/// Byte store operations by operation, component and status.
pub const FILE_STORAGE_OPERATIONS_TOTAL: &str = "file_storage_operations_total";
/// Help text for [`FILE_STORAGE_OPERATIONS_TOTAL`].
pub const FILE_STORAGE_OPERATIONS_TOTAL_HELP: &str =
    "Total number of file storage operations by outcome";

/// File bytes received in uploads.
pub const FILE_UPLOAD_BYTES_TOTAL: &str = "batch_gateway_file_upload_bytes_total";
/// Help text for [`FILE_UPLOAD_BYTES_TOTAL`].
pub const FILE_UPLOAD_BYTES_TOTAL_HELP: &str = "File bytes received in uploads.";

/// File bytes sent in downloads.
pub const FILE_DOWNLOAD_BYTES_TOTAL: &str = "batch_gateway_file_download_bytes_total";
/// Help text for [`FILE_DOWNLOAD_BYTES_TOTAL`].
pub const FILE_DOWNLOAD_BYTES_TOTAL_HELP: &str = "File bytes sent in downloads.";

/// Requests served as the configured default tenant.
pub const DEFAULT_TENANT_REQUESTS_TOTAL: &str = "batch_gateway_default_tenant_requests_total";
/// Help text for [`DEFAULT_TENANT_REQUESTS_TOTAL`].
pub const DEFAULT_TENANT_REQUESTS_TOTAL_HELP: &str =
    "Requests without the tenant header served as the default tenant.";
