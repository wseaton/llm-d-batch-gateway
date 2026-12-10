//! Streaming [`FormSource`] over `on_request_body` chunks pushed from Envoy's
//! worker thread into a `tokio::sync::mpsc` channel, parsed incrementally by
//! `multer`.

use std::{
    pin::Pin,
    task::{Context, Poll},
};

use batch_gateway_core::api::upload::{FormError, FormPart, FormSource};
use bytes::Bytes;
use futures::Stream;
use tokio::sync::mpsc;

const INVALID_BOUNDARY: &str = "Invalid `boundary` for `multipart/form-data` request";

/// Parse the multipart boundary from a `Content-Type` header value.
pub(crate) fn parse_boundary(content_type: Option<&str>) -> Result<String, FormError> {
    content_type
        .and_then(|ct| multer::parse_boundary(ct).ok())
        .ok_or_else(|| FormError::Malformed(INVALID_BOUNDARY.to_owned()))
}

/// Stream adapter over an `mpsc::UnboundedReceiver` of body chunks.
struct ChannelStream {
    rx: mpsc::UnboundedReceiver<Result<Bytes, FormError>>,
}

impl Stream for ChannelStream {
    type Item = Result<Bytes, FormError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
}

/// Incremental `multipart/form-data` form fed chunk-by-chunk from Envoy's
/// `on_request_body` callback.
pub(crate) struct StreamingForm {
    multipart: multer::Multipart<'static>,
}

impl StreamingForm {
    /// Create a streaming multipart parser from a validated `boundary` and
    /// chunk receiver `rx`.
    pub(crate) fn new(
        boundary: String,
        rx: mpsc::UnboundedReceiver<Result<Bytes, FormError>>,
    ) -> Self {
        Self {
            multipart: multer::Multipart::new(ChannelStream { rx }, boundary),
        }
    }
}

/// One field of a [`StreamingForm`].
pub(crate) struct StreamingPart {
    field: multer::Field<'static>,
}

impl FormSource for StreamingForm {
    type Part<'a> = StreamingPart;

    async fn next_part(&mut self) -> Result<Option<StreamingPart>, FormError> {
        self.multipart
            .next_field()
            .await
            .map(|field| field.map(|field| StreamingPart { field }))
            .map_err(|error| form_error(&error))
    }
}

impl FormPart for StreamingPart {
    fn name(&self) -> Option<&str> {
        self.field.name()
    }

    fn file_name(&self) -> Option<&str> {
        self.field.file_name()
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FormError> {
        self.field
            .chunk()
            .await
            .map_err(|error| form_error(&error))
    }
}

fn form_error(error: &multer::Error) -> FormError {
    match error {
        multer::Error::StreamReadFailed(source) => {
            if let Some(form_err) = source.downcast_ref::<FormError>() {
                return form_err.clone();
            }
            FormError::Interrupted(source.to_string())
        }
        other => FormError::Malformed(other.to_string()),
    }
}
