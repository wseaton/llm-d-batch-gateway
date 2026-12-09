//! [`FormSource`] over a request body that praxis has already buffered,
//! parsed with `multer`. The bytes of file parts are counted as uploaded as
//! they are read.

use std::convert::Infallible;

use batch_gateway_core::api::upload::{FormError, FormPart, FormSource};
use bytes::Bytes;
use futures::{future, stream};

use crate::instrumentation::uploaded;

/// The message for a missing or invalid `multipart/form-data` boundary.
const INVALID_BOUNDARY: &str = "Invalid `boundary` for `multipart/form-data` request";

/// A buffered `multipart/form-data` body.
pub(crate) struct BufferedForm {
    /// The parser over the body.
    multipart: multer::Multipart<'static>,
}

impl BufferedForm {
    /// The form in `body`, delimited by the boundary of `content_type`.
    ///
    /// # Errors
    ///
    /// Returns [`FormError::Malformed`] when `content_type` is absent or
    /// has no valid `multipart/form-data` boundary.
    pub(crate) fn new(content_type: Option<&str>, body: Bytes) -> Result<Self, FormError> {
        let boundary = content_type
            .and_then(|content_type| multer::parse_boundary(content_type).ok())
            .ok_or_else(|| FormError::Malformed(INVALID_BOUNDARY.to_owned()))?;
        let body = stream::once(future::ready(Ok::<Bytes, Infallible>(body)));
        Ok(Self {
            multipart: multer::Multipart::new(body, boundary),
        })
    }
}

/// One part of a [`BufferedForm`].
pub(crate) struct BufferedPart {
    /// The part.
    field: multer::Field<'static>,
}

impl FormSource for BufferedForm {
    type Part<'a> = BufferedPart;

    async fn next_part(&mut self) -> Result<Option<BufferedPart>, FormError> {
        self.multipart
            .next_field()
            .await
            .map(|field| field.map(|field| BufferedPart { field }))
            .map_err(|error| form_error(&error))
    }
}

impl FormPart for BufferedPart {
    fn name(&self) -> Option<&str> {
        self.field.name()
    }

    fn file_name(&self) -> Option<&str> {
        self.field.file_name()
    }

    async fn chunk(&mut self) -> Result<Option<Bytes>, FormError> {
        let chunk = self
            .field
            .chunk()
            .await
            .map_err(|error| form_error(&error))?;
        if let Some(bytes) = &chunk
            && self.field.file_name().is_some()
        {
            uploaded(bytes.len());
        }
        Ok(chunk)
    }
}

/// A parser failure as a malformed form.
fn form_error(error: &multer::Error) -> FormError {
    FormError::Malformed(error.to_string())
}

#[cfg(test)]
mod tests {
    use batch_gateway_core::api::upload::{FormError, FormPart as _, FormSource as _};
    use bytes::Bytes;

    use crate::upload::BufferedForm;

    const CONTENT_TYPE: &str = "multipart/form-data; boundary=XyZ";

    async fn parts(
        form: &mut BufferedForm,
    ) -> Result<Vec<(Option<String>, Option<String>, Vec<u8>)>, FormError> {
        let mut parts = Vec::new();
        while let Some(mut part) = form.next_part().await? {
            let name = part.name().map(str::to_owned);
            let file_name = part.file_name().map(str::to_owned);
            let mut content = Vec::new();
            while let Some(chunk) = part.chunk().await? {
                content.extend_from_slice(&chunk);
            }
            parts.push((name, file_name, content));
        }
        Ok(parts)
    }

    #[tokio::test]
    async fn parts_come_back_in_order_with_names_and_bytes() {
        let body = "--XyZ\r\n\
            Content-Disposition: form-data; name=\"purpose\"\r\n\r\n\
            batch\r\n\
            --XyZ\r\n\
            Content-Disposition: form-data; name=\"file\"; filename=\"in.jsonl\"\r\n\
            Content-Type: application/jsonl\r\n\r\n\
            {\"a\":1}\n{\"b\":2}\n\r\n\
            --XyZ--\r\n";
        let mut form = BufferedForm::new(Some(CONTENT_TYPE), Bytes::from(body)).unwrap();
        let parts = parts(&mut form).await.unwrap();
        assert_eq!(
            parts,
            vec![
                (Some("purpose".to_owned()), None, b"batch".to_vec()),
                (
                    Some("file".to_owned()),
                    Some("in.jsonl".to_owned()),
                    b"{\"a\":1}\n{\"b\":2}\n".to_vec()
                ),
            ]
        );
        assert!(form.next_part().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn bad_content_types_and_truncated_bodies_are_malformed() {
        for content_type in [None, Some("application/json"), Some("multipart/form-data")] {
            let error = BufferedForm::new(content_type, Bytes::new()).err().unwrap();
            assert_eq!(
                error,
                FormError::Malformed(
                    "Invalid `boundary` for `multipart/form-data` request".to_owned()
                ),
                "{content_type:?}"
            );
        }

        let truncated =
            "--XyZ\r\nContent-Disposition: form-data; name=\"file\"; filename=\"a\"\r\n\r\nabc";
        let mut form = BufferedForm::new(Some(CONTENT_TYPE), Bytes::from(truncated)).unwrap();
        let error = parts(&mut form).await.unwrap_err();
        assert!(matches!(error, FormError::Malformed(_)), "{error:?}");

        let mut empty = BufferedForm::new(Some(CONTENT_TYPE), Bytes::new()).unwrap();
        let result = parts(&mut empty).await;
        assert!(matches!(result, Err(FormError::Malformed(_))), "{result:?}");
    }
}
