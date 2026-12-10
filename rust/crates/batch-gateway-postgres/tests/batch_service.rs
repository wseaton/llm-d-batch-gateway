//! The default Batch service over the Postgres batch catalog and the real
//! Files service with a local filesystem byte store: create with real input
//! files, sealed pass-through headers, every validation error, retrieve,
//! list and cancel.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

mod common;

use std::{collections::BTreeMap, time::Duration};

use batch_gateway_core::{
    batches::{
        catalog::BatchCatalog as _,
        completion_window::CompletionWindowBounds,
        contracts::{BatchFileExpirationAfter, CreateBatchRequest},
        endpoint::EndpointAllowlist,
        headers::{PassThroughHeaders, sealing_aad},
        model::{BatchId, BatchInfo, BatchListLimit, BatchListQuery, BatchStatus, RequestCounts},
        service::{
            BatchService as _, BatchServiceError,
            default::{BatchServiceConfig, DefaultBatchService},
        },
    },
    files::{
        contracts::{ExpirationAnchor, FilePurpose, UploadPurpose},
        model::{FileExpiration, FileId, FileInfo, FileUploadMetadata},
        service::{
            FileService as _,
            default::{DefaultFileService, FileServiceConfig},
        },
        store::object_store_adapter::ObjectStoreFileStore,
    },
    ids::OpensslRandom,
    owner::StateOwner,
    sealing::{SealedBytes, Sealer, SealingSettings, sealer::EnvelopeSealer},
    trace_context::TraceContext,
};
use batch_gateway_postgres::{
    batches::{PostgresBatchCatalog, schema::batches_table},
    files::PostgresFileCatalog,
};
use bytes::Bytes;
use common::{Postgres, TempDir, owner};
use sqlx::AssertSqlSafe;

/// The services, their catalogs, the sealer and the byte-store directory.
struct Harness {
    pg: Postgres,
    file_catalog: PostgresFileCatalog,
    batch_catalog: PostgresBatchCatalog,
    files: Files,
    sealer: EnvelopeSealer,
    service: DefaultBatchService<PostgresBatchCatalog, Files>,
    _dir: TempDir,
    _keys: TempDir,
}

/// The Files service over the Postgres catalog and a local directory.
type Files = DefaultFileService<PostgresFileCatalog, ObjectStoreFileStore>;

/// A symmetric sealer with a fresh key file in `keys`.
fn sealer(keys: &TempDir) -> EnvelopeSealer {
    let key = keys.path().join("sealing.key");
    std::fs::write(&key, format!("{}\n", "a0b1".repeat(16))).unwrap();
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let settings: SealingSettings = serde_json::from_value(serde_json::json!({
        "symmetric": {"active_key": "k1", "keys": [{"id": "k1", "file": key}]},
    }))
    .unwrap();
    settings.build().unwrap()
}

impl Harness {
    async fn new() -> Self {
        Self::with_config(BatchServiceConfig {
            endpoints: EndpointAllowlist::new(["/v1/classify"]).unwrap(),
            completion_window: CompletionWindowBounds::default(),
        })
        .await
    }

    async fn with_config(config: BatchServiceConfig) -> Self {
        let pg = Postgres::start().await;
        let file_catalog = pg.catalog(1 << 20).await;
        let dir = TempDir::new();
        let store = ObjectStoreFileStore::local(dir.path(), Duration::from_secs(3_600)).unwrap();
        let files = DefaultFileService::new(
            file_catalog.clone(),
            store,
            OpensslRandom,
            FileServiceConfig::default(),
        )
        .unwrap();
        let table = batches_table(&pg.table_name("batches")).unwrap();
        let batch_catalog = PostgresBatchCatalog::new(pg.db.clone(), table)
            .await
            .unwrap();
        let keys = TempDir::new();
        let sealer = sealer(&keys);
        let service = DefaultBatchService::new(
            batch_catalog.clone(),
            files.clone(),
            OpensslRandom,
            sealer.clone(),
            config,
        );
        Self {
            pg,
            file_catalog,
            batch_catalog,
            files,
            sealer,
            service,
            _dir: dir,
            _keys: keys,
        }
    }

    async fn upload(&self, owner: &StateOwner, content: &[u8], purpose: UploadPurpose) -> FileInfo {
        let mut session = self
            .files
            .begin_upload(owner, "input.jsonl".to_owned(), None)
            .await
            .unwrap();
        session
            .write_chunk(Bytes::copy_from_slice(content))
            .await
            .unwrap();
        session
            .finish(FileUploadMetadata {
                purpose,
                expires_after: None,
            })
            .await
            .unwrap()
    }

    async fn batch_file(&self, owner: &StateOwner) -> FileId {
        self.upload(
            owner,
            b"{\"custom_id\": \"1\", \"method\": \"POST\", \"url\": \"/v1/chat/completions\", \"body\": {}}\n",
            UploadPurpose::Batch,
        )
        .await
        .id
    }

    async fn create(
        &self,
        owner: &StateOwner,
        request: CreateBatchRequest,
    ) -> Result<BatchInfo, BatchServiceError> {
        self.service
            .create(owner, request, PassThroughHeaders::default(), None)
            .await
    }

    /// The stored `(traceparent, tracestate)` columns of a batch.
    async fn trace_columns(&self, id: &BatchId) -> (Option<String>, Option<String>) {
        sqlx::query_as(AssertSqlSafe(format!(
            "SELECT traceparent, tracestate FROM {} WHERE id = $1",
            self.batch_catalog.table()
        )))
        .bind(id.as_str())
        .fetch_one(&self.pg.pool)
        .await
        .unwrap()
    }

    /// The stored `pass_through_headers` column of a batch.
    async fn sealed_headers(&self, id: &BatchId) -> Option<Vec<u8>> {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT pass_through_headers FROM {} WHERE id = $1",
            self.batch_catalog.table()
        )))
        .bind(id.as_str())
        .fetch_one(&self.pg.pool)
        .await
        .unwrap()
    }

    async fn batch_rows(&self) -> i64 {
        sqlx::query_scalar(AssertSqlSafe(format!(
            "SELECT count(*) FROM {}",
            self.batch_catalog.table()
        )))
        .fetch_one(&self.pg.pool)
        .await
        .unwrap()
    }

    /// Set columns of a batch row directly, standing in for the worker.
    async fn set(&self, id: &BatchId, assignments: &str) {
        sqlx::query(AssertSqlSafe(format!(
            "UPDATE {} SET {assignments} WHERE id = $1",
            self.batch_catalog.table()
        )))
        .bind(id.as_str())
        .execute(&self.pg.pool)
        .await
        .unwrap();
    }
}

fn request(input_file_id: &FileId) -> CreateBatchRequest {
    CreateBatchRequest {
        input_file_id: Some(input_file_id.to_string()),
        endpoint: Some("/v1/chat/completions".to_owned()),
        completion_window: Some("24h".to_owned()),
        metadata: None,
        output_expires_after: None,
    }
}

fn list_query(limit: u32, after: Option<BatchId>) -> BatchListQuery {
    BatchListQuery {
        limit: BatchListLimit::new(limit).unwrap(),
        after,
    }
}

#[tokio::test]
async fn create_records_a_validating_batch_for_a_real_input_file() {
    let h = Harness::new().await;
    let a = owner("t1", "alice");
    let input = h.batch_file(&a).await;
    let mut headers = PassThroughHeaders::default();
    headers
        .insert("X-Api-Key", "hunter2-SECRET-MARKER")
        .unwrap();
    headers
        .insert("Authorization", "Bearer token-SECRET-MARKER")
        .unwrap();
    let trace = TraceContext::from_stored(
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        Some("vendor=opaque"),
    )
    .unwrap();
    let created = h
        .service
        .create(
            &a,
            CreateBatchRequest {
                endpoint: Some("/v1/classify".to_owned()),
                completion_window: Some("1h".to_owned()),
                metadata: Some(BTreeMap::from([("job".to_owned(), "nightly".to_owned())])),
                output_expires_after: Some(BatchFileExpirationAfter {
                    anchor: ExpirationAnchor::CreatedAt,
                    seconds: 3_600,
                }),
                ..request(&input)
            },
            headers.clone(),
            Some(trace),
        )
        .await
        .unwrap();
    assert!(created.id.as_str().starts_with("batch_"));
    assert_eq!(created.id.as_str().len(), 38);
    assert_eq!(created.status, BatchStatus::Validating);
    assert_eq!(created.input_file_id, input);
    assert_eq!(created.endpoint.as_str(), "/v1/classify");
    assert_eq!(created.completion_window.as_str(), "1h");
    assert_eq!(
        created.timestamps.expires_at,
        created.timestamps.created_at + 3_600
    );
    assert_eq!(created.request_counts, RequestCounts::default());
    assert_eq!(
        created.metadata.as_ref().unwrap().as_map()["job"],
        "nightly"
    );
    assert_eq!(
        created.output_expires_after,
        Some(FileExpiration::try_from(3_600).unwrap())
    );
    assert_eq!(h.service.retrieve(&a, &created.id).await.unwrap(), created);
    assert_eq!(
        h.batch_catalog.get(&a, &created.id).await.unwrap().unwrap(),
        created
    );
    let stored = h.sealed_headers(&created.id).await.unwrap();
    assert!(
        !stored
            .windows(b"SECRET-MARKER".len())
            .any(|w| w == b"SECRET-MARKER"),
        "no header value is stored in the clear"
    );
    assert!(!stored.windows(b"hunter2".len()).any(|w| w == b"hunter2"));
    let sealed = SealedBytes::from_stored(stored);
    let opened = h
        .sealer
        .open(&sealing_aad(a.tenant_id(), &created.id), &sealed)
        .unwrap();
    assert_eq!(PassThroughHeaders::decode(&opened).unwrap(), headers);

    assert_eq!(
        h.trace_columns(&created.id).await,
        (
            Some("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01".to_owned()),
            Some("vendor=opaque".to_owned())
        ),
        "the trace context is stored unsealed"
    );

    let second = h.create(&a, request(&input)).await.unwrap();
    assert_ne!(second.id, created.id, "each create draws a fresh id");
    assert_eq!(h.trace_columns(&second.id).await, (None, None));
    assert_eq!(second.metadata, None);
    assert!(
        h.sealer
            .open(&sealing_aad(a.tenant_id(), &second.id), &sealed)
            .is_err(),
        "headers sealed for one batch do not open for another"
    );
    assert!(
        h.sealer
            .open(&sealing_aad("t2", &created.id), &sealed)
            .is_err(),
        "headers sealed for one tenant do not open for another"
    );
    let empty = h
        .sealer
        .open(
            &sealing_aad(a.tenant_id(), &second.id),
            &SealedBytes::from_stored(h.sealed_headers(&second.id).await.unwrap()),
        )
        .unwrap();
    assert!(PassThroughHeaders::decode(&empty).unwrap().is_empty());
}

#[tokio::test]
async fn input_file_content_is_not_validated_at_create() {
    let h = Harness::new().await;
    let a = owner("t1", "alice");
    let garbage = h.upload(&a, b"not json at all", UploadPurpose::Batch).await;
    let created = h.create(&a, request(&garbage.id)).await.unwrap();
    assert_eq!(created.status, BatchStatus::Validating);
}

#[tokio::test]
async fn unusable_input_files_are_rejected() {
    let h = Harness::new().await;
    let (a, other) = (owner("t1", "alice"), owner("t2", "alice"));

    let missing = format!("file-{:032x}", 1);
    let foreign = h.batch_file(&other).await;
    let deleted = h.batch_file(&a).await;
    h.files.delete(&a, &deleted).await.unwrap();
    let expired = h.batch_file(&a).await;
    sqlx::query(AssertSqlSafe(format!(
        "UPDATE {} SET expires_at = 1 WHERE id = $1",
        h.file_catalog.table()
    )))
    .bind(expired.as_str())
    .execute(&h.pg.pool)
    .await
    .unwrap();
    for id in [
        missing.clone(),
        "file_not-an-id".to_owned(),
        String::new(),
        foreign.to_string(),
        deleted.to_string(),
    ] {
        let error = h
            .create(
                &a,
                CreateBatchRequest {
                    input_file_id: Some(id.clone()),
                    ..request(&foreign)
                },
            )
            .await
            .unwrap_err();
        assert!(
            matches!(&error, BatchServiceError::InputFileNotFound { input_file_id } if *input_file_id == id),
            "{id}: {error:?}"
        );
        let rendered = error.to_http_error(None);
        assert_eq!(
            (rendered.status, rendered.body.error.param.as_deref()),
            (400, Some("input_file_id"))
        );
    }

    let notes = h.upload(&a, b"notes", UploadPurpose::UserData).await;
    let error = h.create(&a, request(&notes.id)).await.unwrap_err();
    assert!(
        matches!(
            &error,
            BatchServiceError::InputFileWrongPurpose { input_file_id, purpose: FilePurpose::UserData }
                if *input_file_id == notes.id
        ),
        "{error:?}"
    );
    assert_eq!(error.to_http_error(None).status, 400);
    assert_eq!(h.batch_rows().await, 0);
    let accepted = h.create(&a, request(&expired)).await.unwrap();
    assert_eq!(
        accepted.input_file_id, expired,
        "an expired input file is usable until the reaper marks it"
    );
}

#[tokio::test]
async fn every_validation_error_is_reported_before_the_input_file_is_checked() {
    let h = Harness::with_config(BatchServiceConfig {
        endpoints: EndpointAllowlist::default(),
        completion_window: CompletionWindowBounds::new(
            Duration::from_secs(2),
            Duration::from_secs(86_400),
        )
        .unwrap(),
    })
    .await;
    let a = owner("t1", "alice");
    let unknown_file = format!("file-{:032x}", 7).parse::<FileId>().unwrap();
    let base = request(&unknown_file);
    let many: BTreeMap<String, String> =
        (0..17).map(|i| (format!("k{i}"), "v".to_owned())).collect();
    let expires = |seconds: i64| {
        Some(BatchFileExpirationAfter {
            anchor: ExpirationAnchor::CreatedAt,
            seconds,
        })
    };
    let cases = [
        (
            CreateBatchRequest {
                input_file_id: None,
                ..base.clone()
            },
            "input_file_id",
        ),
        (
            CreateBatchRequest {
                endpoint: None,
                ..base.clone()
            },
            "endpoint",
        ),
        (
            CreateBatchRequest {
                endpoint: Some("/v1/bogus".to_owned()),
                ..base.clone()
            },
            "endpoint",
        ),
        (
            CreateBatchRequest {
                endpoint: Some("/v1/classify".to_owned()),
                ..base.clone()
            },
            "endpoint",
        ),
        (
            CreateBatchRequest {
                completion_window: None,
                ..base.clone()
            },
            "completion_window",
        ),
        (
            CreateBatchRequest {
                completion_window: Some("banana".to_owned()),
                ..base.clone()
            },
            "completion_window",
        ),
        (
            CreateBatchRequest {
                completion_window: Some("1s".to_owned()),
                ..base.clone()
            },
            "completion_window",
        ),
        (
            CreateBatchRequest {
                completion_window: Some("25h".to_owned()),
                ..base.clone()
            },
            "completion_window",
        ),
        (
            CreateBatchRequest {
                metadata: Some(many),
                ..base.clone()
            },
            "metadata",
        ),
        (
            CreateBatchRequest {
                metadata: Some(BTreeMap::from([("k".repeat(65), "v".to_owned())])),
                ..base.clone()
            },
            "metadata",
        ),
        (
            CreateBatchRequest {
                metadata: Some(BTreeMap::from([("k".to_owned(), "v".repeat(513))])),
                ..base.clone()
            },
            "metadata",
        ),
        (
            CreateBatchRequest {
                metadata: Some(BTreeMap::from([("k".to_owned(), "a\u{0}b".to_owned())])),
                ..base.clone()
            },
            "metadata",
        ),
        (
            CreateBatchRequest {
                metadata: Some(BTreeMap::from([("k\u{0}".to_owned(), "v".to_owned())])),
                ..base.clone()
            },
            "metadata",
        ),
        (
            CreateBatchRequest {
                output_expires_after: expires(60),
                ..base.clone()
            },
            "output_expires_after.seconds",
        ),
        (
            CreateBatchRequest {
                output_expires_after: expires(2_592_001),
                ..base.clone()
            },
            "output_expires_after.seconds",
        ),
    ];
    for (request, param) in cases {
        let error = h.create(&a, request.clone()).await.unwrap_err();
        let BatchServiceError::InvalidField(field) = &error else {
            panic!("{request:?}: expected InvalidField, got {error:?}");
        };
        assert_eq!(field.field, param, "{request:?}");
        let rendered = error.to_http_error(None);
        assert_eq!(rendered.status, 400);
        assert_eq!(rendered.body.error.param.as_deref(), Some(param));
    }
    assert!(matches!(
        h.create(&a, base).await,
        Err(BatchServiceError::InputFileNotFound { .. })
    ));
    assert_eq!(h.batch_rows().await, 0);

    let input = h.batch_file(&a).await;
    let short = h
        .create(
            &a,
            CreateBatchRequest {
                completion_window: Some("2s".to_owned()),
                ..request(&input)
            },
        )
        .await
        .unwrap();
    assert_eq!(
        short.timestamps.expires_at,
        short.timestamps.created_at + 2,
        "operators can allow short windows"
    );
}

#[tokio::test]
async fn retrieve_and_list_are_tenant_scoped_and_paged() {
    let h = Harness::new().await;
    let (alice, bob, other) = (
        owner("t1", "alice"),
        owner("t1", "bob"),
        owner("t2", "carol"),
    );
    let input = h.batch_file(&alice).await;
    let mut created = Vec::new();
    for _ in 0..5 {
        created.push(h.create(&alice, request(&input)).await.unwrap());
    }
    let foreign_input = h.batch_file(&other).await;
    let foreign = h.create(&other, request(&foreign_input)).await.unwrap();
    let mut newest_first = created.clone();
    newest_first
        .sort_by(|x, y| (y.timestamps.created_at, &y.id).cmp(&(x.timestamps.created_at, &x.id)));

    let first = h.service.list(&bob, &list_query(2, None)).await.unwrap();
    assert_eq!(first.data, newest_first[..2]);
    assert!(first.has_more);
    let rest = h
        .service
        .list(
            &bob,
            &list_query(10, first.data.last().map(|b| b.id.clone())),
        )
        .await
        .unwrap();
    assert_eq!(rest.data, newest_first[2..]);
    assert!(!rest.has_more);
    assert!(matches!(
        h.service
            .list(&alice, &list_query(10, Some(foreign.id.clone())))
            .await,
        Err(BatchServiceError::CursorNotFound)
    ));
    let theirs = h.service.list(&other, &list_query(10, None)).await.unwrap();
    assert_eq!(theirs.data, std::slice::from_ref(&foreign));

    assert_eq!(
        h.service.retrieve(&bob, &created[0].id).await.unwrap(),
        created[0]
    );
    for (who, id) in [(&alice, &foreign.id), (&other, &created[0].id)] {
        let error = h.service.retrieve(who, id).await.unwrap_err();
        assert!(matches!(error, BatchServiceError::NotFound), "{error:?}");
        assert_eq!(error.to_http_error(Some(id.as_str())).status, 404);
    }
}

#[tokio::test]
async fn cancel_flows() {
    let h = Harness::new().await;
    let (a, other) = (owner("t1", "alice"), owner("t2", "alice"));
    let input = h.batch_file(&a).await;

    let pending = h.create(&a, request(&input)).await.unwrap();
    let cancelled = h.service.cancel(&a, &pending.id).await.unwrap();
    assert_eq!(cancelled.status, BatchStatus::Cancelled);
    assert!(cancelled.timestamps.cancelled_at.is_some());
    assert_eq!(h.service.cancel(&a, &pending.id).await.unwrap(), cancelled);
    assert_eq!(
        h.service.retrieve(&a, &pending.id).await.unwrap(),
        cancelled
    );

    let running = h.create(&a, request(&input)).await.unwrap();
    h.set(
        &running.id,
        "status = 'in_progress', in_progress_at = created_at, worker_id = 'w1', epoch = 1, \
         lease_expires_at = floor(extract(epoch FROM now()))::bigint + 60",
    )
    .await;
    let cancelling = h.service.cancel(&a, &running.id).await.unwrap();
    assert_eq!(cancelling.status, BatchStatus::Cancelling);
    assert_eq!(cancelling.timestamps.cancelled_at, None);
    assert_eq!(h.service.cancel(&a, &running.id).await.unwrap(), cancelling);

    let done = h.create(&a, request(&input)).await.unwrap();
    h.set(&done.id, "status = 'completed', completed_at = created_at")
        .await;
    let error = h.service.cancel(&a, &done.id).await.unwrap_err();
    assert!(
        matches!(
            error,
            BatchServiceError::NotCancellable {
                status: BatchStatus::Completed
            }
        ),
        "{error:?}"
    );
    assert_eq!(error.to_http_error(Some(done.id.as_str())).status, 409);

    let error = h.service.cancel(&other, &running.id).await.unwrap_err();
    assert!(matches!(error, BatchServiceError::NotFound), "{error:?}");
    let missing: BatchId = format!("batch_{:032x}", 1).parse().unwrap();
    assert!(matches!(
        h.service.cancel(&a, &missing).await,
        Err(BatchServiceError::NotFound)
    ));
}
