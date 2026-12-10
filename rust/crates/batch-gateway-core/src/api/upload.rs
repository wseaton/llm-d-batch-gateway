//! The `createFile` multipart form: the boundary adapters implement over
//! their multipart parser, and the field-level validation of the form.
//!
//! Fields may arrive in any order; in particular `purpose` may follow the
//! file bytes, so the upload session starts when the file part starts and
//! the form is validated as a whole at its end.

use std::{future::Future, time::Duration};

use bytes::Bytes;

use crate::{
    api::response::invalid_request,
    error::HttpError,
    files::{
        contracts::{InvalidField, UploadPurpose},
        model::{FileExpiration, FileUploadMetadata},
        service::FileServiceError,
    },
};

/// Longest accepted value of a text field, in bytes.
pub const MAX_TEXT_FIELD_BYTES: usize = 4_096;

/// A failure reading the multipart request body.
#[derive(Clone, Debug, Eq, PartialEq, thiserror::Error)]
pub enum FormError {
    /// The body exceeded the adapter's limit; answered with 413.
    #[error("request body exceeds the limit of {limit} bytes")]
    TooLarge {
        /// The limit in bytes.
        limit: u64,
    },
    /// The body is not a well-formed `multipart/form-data` form; answered
    /// with 400.
    #[error("malformed multipart form: {0}")]
    Malformed(String),
    /// Reading the body failed, for example because the client went away;
    /// answered with 400.
    #[error("request body read failed: {0}")]
    Interrupted(String),
}

impl FormError {
    /// The envelope answering this failure.
    #[must_use]
    pub fn to_http_error(&self) -> HttpError {
        match self {
            Self::TooLarge { limit } => invalid_request(
                413,
                format!("The request body exceeds the limit of {limit} bytes."),
                None,
            ),
            Self::Malformed(reason) => invalid_request(
                400,
                format!("The multipart form is malformed: {reason}"),
                None,
            ),
            Self::Interrupted(_reason) => {
                invalid_request(400, "The request body could not be read.".to_owned(), None)
            }
        }
    }
}

/// One part of a multipart form, read incrementally.
pub trait FormPart: Send {
    /// The part's form field name.
    fn name(&self) -> Option<&str>;

    /// The part's file name, present for file parts.
    fn file_name(&self) -> Option<&str>;

    /// The next chunk of the part's content, or `None` at its end.
    ///
    /// # Errors
    ///
    /// Returns [`FormError`] when the body cannot be read or parsed.
    fn chunk(&mut self) -> impl Future<Output = Result<Option<Bytes>, FormError>> + Send;
}

/// A multipart form read part by part. Each part is read to its end, or
/// dropped, before the next one is requested.
pub trait FormSource: Send {
    /// A part borrowed from the source.
    type Part<'a>: FormPart
    where
        Self: 'a;

    /// The next part, or `None` after the last one.
    ///
    /// # Errors
    ///
    /// Returns [`FormError`] when the body cannot be read or parsed.
    fn next_part(
        &mut self,
    ) -> impl Future<Output = Result<Option<Self::Part<'_>>, FormError>> + Send;
}

/// A field of the `createFile` form.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum UploadField {
    /// `file`: the file bytes.
    File,
    /// `purpose`.
    Purpose,
    /// `expires_after[anchor]`.
    ExpiresAnchor,
    /// `expires_after[seconds]`.
    ExpiresSeconds,
}

impl UploadField {
    /// Classify a part by its field name.
    ///
    /// # Errors
    ///
    /// Returns a 400 envelope for a part without a name or with an
    /// unrecognized name.
    pub fn classify(name: Option<&str>) -> Result<Self, HttpError> {
        match name {
            Some("file") => Ok(Self::File),
            Some("purpose") => Ok(Self::Purpose),
            Some("expires_after[anchor]") => Ok(Self::ExpiresAnchor),
            Some("expires_after[seconds]") => Ok(Self::ExpiresSeconds),
            Some(other) => Err(invalid_request(
                400,
                format!("Unrecognized request argument supplied: {other}"),
                Some(other),
            )),
            None => Err(invalid_request(
                400,
                "The multipart form has a part without a name.".to_owned(),
                None,
            )),
        }
    }

    /// The field name on the wire.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Purpose => "purpose",
            Self::ExpiresAnchor => "expires_after[anchor]",
            Self::ExpiresSeconds => "expires_after[seconds]",
        }
    }
}

/// The fields of a `createFile` form seen so far, each validated as it
/// arrives.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct UploadForm {
    /// Whether the file part was seen.
    file: bool,
    /// The `purpose` field.
    purpose: Option<UploadPurpose>,
    /// Whether a valid `expires_after[anchor]` field was seen.
    anchor: bool,
    /// The `expires_after[seconds]` field.
    seconds: Option<FileExpiration>,
}

impl UploadForm {
    /// Record the start of the file part.
    ///
    /// # Errors
    ///
    /// Returns a 400 envelope for a second file part or a file part without
    /// a file name.
    pub fn file(&mut self, file_name: Option<&str>) -> Result<(), HttpError> {
        if self.file {
            return Err(duplicate(UploadField::File));
        }
        if file_name.is_none_or(str::is_empty) {
            return Err(invalid_request(
                400,
                "The 'file' part must be a file with a filename.".to_owned(),
                Some("file"),
            ));
        }
        self.file = true;
        Ok(())
    }

    /// Record a text field. `field` is never [`UploadField::File`].
    ///
    /// # Errors
    ///
    /// Returns a 400 envelope naming the field for a repeated field or an
    /// invalid value.
    pub fn text(&mut self, field: UploadField, value: &str) -> Result<(), HttpError> {
        let field_error =
            |error: InvalidField| FileServiceError::InvalidField(error).to_http_error(None);
        match field {
            UploadField::File => Err(duplicate(UploadField::File)),
            UploadField::Purpose if self.purpose.is_some() => Err(duplicate(field)),
            UploadField::Purpose => {
                self.purpose = Some(value.parse().map_err(field_error)?);
                Ok(())
            }
            UploadField::ExpiresAnchor if self.anchor => Err(duplicate(field)),
            UploadField::ExpiresAnchor => {
                if value != "created_at" {
                    return Err(field_error(InvalidField::new(
                        "expires_after[anchor]",
                        format!("unsupported anchor `{value}`; the only anchor is `created_at`"),
                    )));
                }
                self.anchor = true;
                Ok(())
            }
            UploadField::ExpiresSeconds if self.seconds.is_some() => Err(duplicate(field)),
            UploadField::ExpiresSeconds => {
                let seconds = value.parse::<u32>().map_err(|error| {
                    field_error(InvalidField::new(
                        "expires_after[seconds]",
                        format!("must be an integer ({error})"),
                    ))
                })?;
                self.seconds = Some(FileExpiration::try_from(seconds).map_err(field_error)?);
                Ok(())
            }
        }
    }

    /// Check the complete form and build the upload metadata. Without
    /// `expires_after`, `default_expiration` applies; `None` never expires.
    ///
    /// # Errors
    ///
    /// Returns a 400 envelope for a missing `file` or `purpose`, or an
    /// `expires_after` with only one of its two fields.
    pub fn finish(
        &self,
        default_expiration: Option<Duration>,
    ) -> Result<FileUploadMetadata, HttpError> {
        if !self.file {
            return Err(missing(UploadField::File));
        }
        let purpose = self.purpose.ok_or_else(|| missing(UploadField::Purpose))?;
        let expires_after = match (self.anchor, self.seconds) {
            (true, Some(seconds)) => Some(seconds.as_duration()),
            (false, None) => default_expiration,
            (true, None) => return Err(incomplete_expiration(UploadField::ExpiresSeconds)),
            (false, Some(_seconds)) => {
                return Err(incomplete_expiration(UploadField::ExpiresAnchor));
            }
        };
        Ok(FileUploadMetadata {
            purpose,
            expires_after,
        })
    }
}

/// A 400 envelope for a required field that is absent.
fn missing(field: UploadField) -> HttpError {
    invalid_request(
        400,
        format!("Missing required parameter: '{}'.", field.as_str()),
        Some(field.as_str()),
    )
}

/// A 400 envelope for a repeated field.
fn duplicate(field: UploadField) -> HttpError {
    invalid_request(
        400,
        format!("The parameter '{}' must appear once.", field.as_str()),
        Some(field.as_str()),
    )
}

/// A 400 envelope for an `expires_after` missing `absent`.
fn incomplete_expiration(absent: UploadField) -> HttpError {
    invalid_request(
        400,
        "expires_after[anchor] and expires_after[seconds] must be provided together.".to_owned(),
        Some(absent.as_str()),
    )
}

/// A 400 envelope for a text field longer than [`MAX_TEXT_FIELD_BYTES`] or
/// not UTF-8.
pub(crate) fn invalid_text(field: UploadField) -> HttpError {
    invalid_request(
        400,
        format!(
            "The parameter '{}' must be UTF-8 text of at most {MAX_TEXT_FIELD_BYTES} bytes.",
            field.as_str()
        ),
        Some(field.as_str()),
    )
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use crate::{
        api::upload::{FormError, UploadField, UploadForm},
        files::contracts::UploadPurpose,
    };

    fn param(error: &crate::error::HttpError) -> Option<&str> {
        error.body.error.param.as_deref()
    }

    #[test]
    fn fields_are_classified_by_name() {
        assert_eq!(UploadField::classify(Some("file")), Ok(UploadField::File));
        assert_eq!(
            UploadField::classify(Some("purpose")),
            Ok(UploadField::Purpose)
        );
        assert_eq!(
            UploadField::classify(Some("expires_after[anchor]")),
            Ok(UploadField::ExpiresAnchor)
        );
        assert_eq!(
            UploadField::classify(Some("expires_after[seconds]")),
            Ok(UploadField::ExpiresSeconds)
        );
        let unknown = UploadField::classify(Some("model")).unwrap_err();
        assert_eq!(unknown.status, 400);
        assert_eq!(param(&unknown), Some("model"));
        assert_eq!(
            unknown.body.error.message,
            "Unrecognized request argument supplied: model"
        );
        let unnamed = UploadField::classify(None).unwrap_err();
        assert_eq!(param(&unnamed), None);
        for field in [
            UploadField::File,
            UploadField::Purpose,
            UploadField::ExpiresAnchor,
            UploadField::ExpiresSeconds,
        ] {
            assert_eq!(UploadField::classify(Some(field.as_str())), Ok(field));
        }
    }

    #[test]
    fn purpose_may_follow_the_file() {
        let mut form = UploadForm::default();
        form.file(Some("in.jsonl")).unwrap();
        form.text(UploadField::Purpose, "batch").unwrap();
        let metadata = form.finish(None).unwrap();
        assert_eq!(metadata.purpose, UploadPurpose::Batch);
        assert_eq!(metadata.expires_after, None);
    }

    #[test]
    fn expiration_needs_both_fields_and_otherwise_defaults() {
        let default = Duration::from_secs(90 * 86_400);
        let mut form = UploadForm::default();
        form.text(UploadField::Purpose, "user_data").unwrap();
        form.file(Some("a")).unwrap();
        assert_eq!(
            form.finish(Some(default)).unwrap().expires_after,
            Some(default)
        );

        let mut both = form.clone();
        both.text(UploadField::ExpiresSeconds, "7200").unwrap();
        both.text(UploadField::ExpiresAnchor, "created_at").unwrap();
        assert_eq!(
            both.finish(Some(default)).unwrap().expires_after,
            Some(Duration::from_secs(7_200))
        );

        let mut anchor_only = form.clone();
        anchor_only
            .text(UploadField::ExpiresAnchor, "created_at")
            .unwrap();
        let error = anchor_only.finish(None).unwrap_err();
        assert_eq!(param(&error), Some("expires_after[seconds]"));

        let mut seconds_only = form;
        seconds_only
            .text(UploadField::ExpiresSeconds, "3600")
            .unwrap();
        let error = seconds_only.finish(None).unwrap_err();
        assert_eq!(param(&error), Some("expires_after[anchor]"));
        assert_eq!(error.status, 400);
    }

    #[test]
    fn invalid_values_name_their_field() {
        for (field, value) in [
            (UploadField::Purpose, "bogus"),
            (UploadField::Purpose, "batch_output"),
            (UploadField::ExpiresAnchor, "last_active_at"),
            (UploadField::ExpiresSeconds, "soon"),
            (UploadField::ExpiresSeconds, "-1"),
            (UploadField::ExpiresSeconds, "60"),
            (UploadField::ExpiresSeconds, "2592001"),
        ] {
            let error = UploadForm::default().text(field, value).unwrap_err();
            assert_eq!(error.status, 400, "{value}");
            assert_eq!(param(&error), Some(field.as_str()), "{value}");
        }
    }

    #[test]
    fn duplicates_and_missing_fields_are_rejected() {
        let mut form = UploadForm::default();
        form.text(UploadField::Purpose, "batch").unwrap();
        assert_eq!(
            param(&form.text(UploadField::Purpose, "batch").unwrap_err()),
            Some("purpose")
        );
        form.text(UploadField::ExpiresAnchor, "created_at").unwrap();
        assert_eq!(
            param(
                &form
                    .text(UploadField::ExpiresAnchor, "created_at")
                    .unwrap_err()
            ),
            Some("expires_after[anchor]")
        );
        form.text(UploadField::ExpiresSeconds, "3600").unwrap();
        assert!(form.text(UploadField::ExpiresSeconds, "3600").is_err());
        assert_eq!(param(&form.finish(None).unwrap_err()), Some("file"));
        form.file(Some("a.jsonl")).unwrap();
        assert_eq!(
            param(&form.file(Some("b.jsonl")).unwrap_err()),
            Some("file")
        );
        assert!(form.text(UploadField::File, "x").is_err());

        let mut no_purpose = UploadForm::default();
        no_purpose.file(Some("a")).unwrap();
        let error = no_purpose.finish(None).unwrap_err();
        assert_eq!(param(&error), Some("purpose"));
        assert_eq!(
            error.body.error.message,
            "Missing required parameter: 'purpose'."
        );
        assert_eq!(
            param(&UploadForm::default().finish(None).unwrap_err()),
            Some("file")
        );
    }

    #[test]
    fn a_file_part_needs_a_file_name() {
        for name in [None, Some("")] {
            let error = UploadForm::default().file(name).unwrap_err();
            assert_eq!(param(&error), Some("file"));
        }
    }

    #[test]
    fn form_errors_map_to_statuses() {
        assert_eq!(FormError::TooLarge { limit: 5 }.to_http_error().status, 413);
        let malformed = FormError::Malformed("no boundary".to_owned()).to_http_error();
        assert_eq!(malformed.status, 400);
        assert!(malformed.body.error.message.contains("no boundary"));
        assert_eq!(
            FormError::Interrupted("reset".to_owned())
                .to_http_error()
                .status,
            400
        );
    }
}
