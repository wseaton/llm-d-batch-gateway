//! Stable error codes the worker writes into batch errors and error files.

/// The input file is missing, deleted, expired or unreadable.
pub(crate) const INPUT_FILE_UNAVAILABLE: &str = "input_file_unavailable";

/// The input file has no request line.
pub(crate) const EMPTY_FILE: &str = "empty_file";

/// The input file has more request lines than allowed.
pub(crate) const TOO_MANY_LINES: &str = "too_many_lines";

/// The batch's pass-through headers could not be opened.
pub(crate) const HEADERS_UNAVAILABLE: &str = "pass_through_headers_unavailable";

/// The line's model has no route.
pub(crate) const MODEL_NOT_FOUND: &str = "model_not_found";

/// The transport refused the line's request on every attempt.
pub(crate) const DISPATCH_FAILED: &str = "dispatch_failed";

/// Message of lines failed with [`INPUT_FILE_UNAVAILABLE`].
pub(crate) const INPUT_FILE_UNAVAILABLE_MESSAGE: &str =
    "the input file is missing, deleted or expired";

/// Message of lines failed with [`HEADERS_UNAVAILABLE`].
pub(crate) const HEADERS_UNAVAILABLE_MESSAGE: &str =
    "the pass-through headers of the batch could not be opened";

/// Message of lines failed with [`DISPATCH_FAILED`].
pub(crate) const DISPATCH_FAILED_MESSAGE: &str = "the request could not be enqueued for inference";

/// Message of lines failed with `batch_expired`.
pub(crate) const BATCH_EXPIRED_MESSAGE: &str =
    "This request could not be executed before the completion window expired.";

/// Message of lines failed with `batch_cancelled`.
pub(crate) const BATCH_CANCELLED_MESSAGE: &str =
    "This request was not executed because the batch was cancelled.";
