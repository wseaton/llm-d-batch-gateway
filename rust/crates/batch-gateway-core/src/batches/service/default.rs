//! Default implementation of the Batch service.

use async_trait::async_trait;

use crate::{
    batches::{
        catalog::{BatchCatalog, NewBatch},
        completion_window::{CompletionWindow, CompletionWindowBounds},
        contracts::{BatchFileExpirationAfter, CreateBatchRequest},
        endpoint::{Endpoint, EndpointAllowlist},
        headers::{PassThroughHeaders, SealHeadersError},
        metadata::Metadata,
        model::{BatchId, BatchInfo, BatchListQuery, BatchPage},
        service::{BatchService, BatchServiceError},
    },
    files::{
        contracts::{ExpirationAnchor, FilePurpose, InvalidField},
        model::{FileExpiration, FileId, MAX_EXPIRATION_SECONDS, MIN_EXPIRATION_SECONDS},
        service::{FileService, FileServiceError},
    },
    ids::{OpensslRandom, RandomSource},
    owner::StateOwner,
    sealing::sealer::EnvelopeSealer,
    trace_context::TraceContext,
};

/// Request limits of [`DefaultBatchService`].
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct BatchServiceConfig {
    /// Endpoints batches may target.
    pub endpoints: EndpointAllowlist,
    /// Accepted completion windows.
    pub completion_window: CompletionWindowBounds,
}

/// A create request whose fields passed validation.
#[derive(Debug)]
struct ValidRequest {
    /// The requested input file identifier, checked against the Files service
    /// next.
    input_file_id: String,
    /// Accepted endpoint.
    endpoint: Endpoint,
    /// Completion window within the configured bounds.
    completion_window: CompletionWindow,
    /// Metadata within the limits.
    metadata: Option<Metadata>,
    /// Output file expiration.
    output_expires_after: Option<FileExpiration>,
}

impl BatchServiceConfig {
    /// Check every field of `request` in a fixed order and report the first
    /// violation.
    fn validate(&self, request: CreateBatchRequest) -> Result<ValidRequest, InvalidField> {
        let input_file_id = required("input_file_id", request.input_file_id)?;
        let endpoint = self
            .endpoints
            .parse(&required("endpoint", request.endpoint)?)
            .map_err(|error| InvalidField::new("endpoint", error.to_string()))?;
        let completion_window = self
            .completion_window
            .parse(&required("completion_window", request.completion_window)?)
            .map_err(|error| InvalidField::new("completion_window", error.to_string()))?;
        let metadata = request
            .metadata
            .map(Metadata::try_from)
            .transpose()
            .map_err(|error| InvalidField::new("metadata", error.to_string()))?;
        let output_expires_after = request
            .output_expires_after
            .map(output_expiration)
            .transpose()?;
        Ok(ValidRequest {
            input_file_id,
            endpoint,
            completion_window,
            metadata,
            output_expires_after,
        })
    }
}

/// A required field's value, or a missing-parameter error.
fn required(field: &'static str, value: Option<String>) -> Result<String, InvalidField> {
    value.ok_or_else(|| InvalidField::new(field, "required parameter is missing"))
}

/// Validate a requested output file expiration.
fn output_expiration(requested: BatchFileExpirationAfter) -> Result<FileExpiration, InvalidField> {
    let ExpirationAnchor::CreatedAt = requested.anchor;
    u32::try_from(requested.seconds)
        .ok()
        .and_then(|seconds| FileExpiration::try_from(seconds).ok())
        .ok_or_else(|| {
            InvalidField::new(
                "output_expires_after.seconds",
                format!("must be between {MIN_EXPIRATION_SECONDS} and {MAX_EXPIRATION_SECONDS}"),
            )
        })
}

/// Default implementation of [`BatchService`] over a [`BatchCatalog`] `C`
/// and the [`FileService`] `F` that holds input files, drawing identifiers
/// from `R`.
#[derive(Clone, Debug)]
pub struct DefaultBatchService<C, F, R = OpensslRandom> {
    /// Batch records.
    catalog: C,
    /// Input file lookups.
    files: F,
    /// Source of batch identifiers.
    random: R,
    /// Seals pass-through headers before they are stored.
    sealer: EnvelopeSealer,
    /// Request limits.
    config: BatchServiceConfig,
}

impl<C: BatchCatalog, F: FileService, R: RandomSource> DefaultBatchService<C, F, R> {
    /// Create a service over a catalog, the Files service, a random source
    /// and the sealer of pass-through headers.
    #[must_use]
    pub const fn new(
        catalog: C,
        files: F,
        random: R,
        sealer: EnvelopeSealer,
        config: BatchServiceConfig,
    ) -> Self {
        Self {
            catalog,
            files,
            random,
            sealer,
            config,
        }
    }

    /// Resolve the input file within the owner's tenant and check its purpose.
    async fn input_file(
        &self,
        owner: &StateOwner,
        input_file_id: String,
    ) -> Result<FileId, BatchServiceError> {
        let Ok(id) = input_file_id.parse::<FileId>() else {
            return Err(BatchServiceError::InputFileNotFound { input_file_id });
        };
        let info = match self.files.retrieve(owner, &id).await {
            Ok(info) => info,
            Err(FileServiceError::NotFound) => {
                return Err(BatchServiceError::InputFileNotFound { input_file_id });
            }
            Err(error) => return Err(BatchServiceError::InputFile(error)),
        };
        if info.purpose != FilePurpose::Batch {
            return Err(BatchServiceError::InputFileWrongPurpose {
                input_file_id: id,
                purpose: info.purpose,
            });
        }
        Ok(id)
    }
}

#[async_trait]
impl<C: BatchCatalog, F: FileService, R: RandomSource> BatchService
    for DefaultBatchService<C, F, R>
{
    async fn create(
        &self,
        owner: &StateOwner,
        request: CreateBatchRequest,
        pass_through_headers: PassThroughHeaders,
        trace_context: Option<TraceContext>,
    ) -> Result<BatchInfo, BatchServiceError> {
        let request = self
            .config
            .validate(request)
            .map_err(BatchServiceError::InvalidField)?;
        let input_file_id = self.input_file(owner, request.input_file_id).await?;
        let id = BatchId::generate(&self.random).map_err(BatchServiceError::IdGeneration)?;
        let sealed_headers = pass_through_headers
            .seal(&self.sealer, owner.tenant_id(), &id)
            .map_err(|error| match error {
                SealHeadersError::Encoding(error) => BatchServiceError::HeaderEncoding(error),
                SealHeadersError::Sealing(error) => BatchServiceError::Sealing(error),
            })?;
        let batch = NewBatch {
            id,
            owner: owner.clone(),
            endpoint: request.endpoint,
            input_file_id,
            completion_window: request.completion_window,
            metadata: request.metadata,
            output_expires_after: request.output_expires_after,
            sealed_headers,
            trace_context,
        };
        Ok(self.catalog.create(&batch).await?)
    }

    async fn retrieve(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<BatchInfo, BatchServiceError> {
        self.catalog
            .get(owner, id)
            .await?
            .ok_or(BatchServiceError::NotFound)
    }

    async fn list(
        &self,
        owner: &StateOwner,
        query: &BatchListQuery,
    ) -> Result<BatchPage, BatchServiceError> {
        Ok(self.catalog.list(owner, query).await?)
    }

    async fn cancel(
        &self,
        owner: &StateOwner,
        id: &BatchId,
    ) -> Result<BatchInfo, BatchServiceError> {
        self.catalog
            .request_cancel(owner, id)
            .await?
            .ok_or(BatchServiceError::NotFound)
    }
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use crate::{
        batches::{
            completion_window::CompletionWindowBounds,
            contracts::{BatchFileExpirationAfter, CreateBatchRequest},
            endpoint::EndpointAllowlist,
            service::default::BatchServiceConfig,
        },
        files::contracts::{ExpirationAnchor, InvalidField},
    };

    fn valid() -> CreateBatchRequest {
        CreateBatchRequest {
            input_file_id: Some("file-x".to_owned()),
            endpoint: Some("/v1/chat/completions".to_owned()),
            completion_window: Some("24h".to_owned()),
            metadata: None,
            output_expires_after: None,
        }
    }

    fn expiration(seconds: i64) -> Option<BatchFileExpirationAfter> {
        Some(BatchFileExpirationAfter {
            anchor: ExpirationAnchor::CreatedAt,
            seconds,
        })
    }

    fn rejected(config: &BatchServiceConfig, request: CreateBatchRequest) -> InvalidField {
        config.validate(request).unwrap_err()
    }

    #[test]
    fn a_valid_request_is_converted() {
        let config = BatchServiceConfig::default();
        let request = CreateBatchRequest {
            metadata: Some(BTreeMap::from([("k".to_owned(), "v".to_owned())])),
            output_expires_after: expiration(7_200),
            ..valid()
        };
        let accepted = config.validate(request).unwrap();
        assert_eq!(accepted.input_file_id, "file-x");
        assert_eq!(accepted.endpoint.as_str(), "/v1/chat/completions");
        assert_eq!(accepted.completion_window.seconds(), 86_400);
        assert_eq!(accepted.metadata.unwrap().as_map()["k"], "v");
        assert_eq!(accepted.output_expires_after.unwrap().seconds(), 7_200);
        let empty_metadata = CreateBatchRequest {
            metadata: Some(BTreeMap::new()),
            ..valid()
        };
        let bare = config.validate(empty_metadata).unwrap();
        assert!(bare.metadata.unwrap().as_map().is_empty());
    }

    #[test]
    fn every_field_error_names_its_parameter() {
        let config = BatchServiceConfig {
            endpoints: EndpointAllowlist::new(["/v1/classify"]).unwrap(),
            completion_window: CompletionWindowBounds::new(
                Duration::from_secs(60),
                Duration::from_secs(86_400),
            )
            .unwrap(),
        };
        let many: BTreeMap<String, String> =
            (0..17).map(|i| (format!("k{i}"), "v".to_owned())).collect();
        let cases = [
            (
                CreateBatchRequest {
                    input_file_id: None,
                    ..valid()
                },
                "input_file_id",
                "invalid `input_file_id`: required parameter is missing",
            ),
            (
                CreateBatchRequest {
                    endpoint: None,
                    ..valid()
                },
                "endpoint",
                "invalid `endpoint`: required parameter is missing",
            ),
            (
                CreateBatchRequest {
                    endpoint: Some("/v1/bogus".to_owned()),
                    ..valid()
                },
                "endpoint",
                "invalid `endpoint`: unsupported endpoint `/v1/bogus`",
            ),
            (
                CreateBatchRequest {
                    completion_window: None,
                    ..valid()
                },
                "completion_window",
                "invalid `completion_window`: required parameter is missing",
            ),
            (
                CreateBatchRequest {
                    completion_window: Some("banana".to_owned()),
                    ..valid()
                },
                "completion_window",
                "invalid `completion_window`: must be a duration such as `24h` made of whole-number h, m and s components",
            ),
            (
                CreateBatchRequest {
                    completion_window: Some("59s".to_owned()),
                    ..valid()
                },
                "completion_window",
                "invalid `completion_window`: must be between 60 and 86400 seconds",
            ),
            (
                CreateBatchRequest {
                    metadata: Some(many),
                    ..valid()
                },
                "metadata",
                "invalid `metadata`: at most 16 pairs are allowed, got 17",
            ),
        ];
        for (request, field, message) in cases {
            let error = rejected(&config, request);
            assert_eq!(error.field, field);
            assert_eq!(error.to_string(), message);
        }
        for seconds in [
            3_599,
            2_592_001,
            -1,
            0,
            i64::MAX,
            i64::from(u32::MAX) + 3_600,
        ] {
            let error = rejected(
                &config,
                CreateBatchRequest {
                    output_expires_after: expiration(seconds),
                    ..valid()
                },
            );
            assert_eq!(error.field, "output_expires_after.seconds", "{seconds}");
        }
        for seconds in [3_600, 2_592_000] {
            let request = CreateBatchRequest {
                output_expires_after: expiration(seconds),
                ..valid()
            };
            config.validate(request).unwrap();
        }
        let classify = CreateBatchRequest {
            endpoint: Some("/v1/classify".to_owned()),
            ..valid()
        };
        assert_eq!(
            config.validate(classify).unwrap().endpoint.as_str(),
            "/v1/classify"
        );
    }

    #[test]
    fn fields_are_checked_in_spec_order() {
        let config = BatchServiceConfig::default();
        let everything_wrong = CreateBatchRequest {
            input_file_id: None,
            endpoint: Some("/v1/bogus".to_owned()),
            completion_window: Some("banana".to_owned()),
            metadata: Some((0..17).map(|i| (format!("k{i}"), String::new())).collect()),
            output_expires_after: expiration(1),
        };
        let mut request = everything_wrong;
        let mut seen = Vec::new();
        while let Err(error) = config.validate(request.clone()) {
            seen.push(error.field);
            match error.field {
                "input_file_id" => request.input_file_id = Some("file-x".to_owned()),
                "endpoint" => request.endpoint = Some("/v1/embeddings".to_owned()),
                "completion_window" => request.completion_window = Some("1h".to_owned()),
                "metadata" => request.metadata = None,
                "output_expires_after.seconds" => request.output_expires_after = None,
                other => panic!("unexpected field {other}"),
            }
        }
        assert_eq!(
            seen,
            [
                "input_file_id",
                "endpoint",
                "completion_window",
                "metadata",
                "output_expires_after.seconds"
            ]
        );
    }
}
