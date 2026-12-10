//! [`ServiceSet`] built from a configuration document against a Postgres
//! container and a filesystem byte store.

#![allow(
    clippy::unwrap_used,
    clippy::panic,
    reason = "test helpers outside #[test] functions fail loudly"
)]

use std::{collections::BTreeMap, path::PathBuf, time::Duration};

use batch_gateway_config::{
    secrets::{self, PROXY_TOKEN_VARIABLE, SHARED_SECRET_OVERRIDES},
    sections::{ApiLimits, SharedConfig, SharedSettings},
    services::{ServiceSet, ServiceSetError},
};
use batch_gateway_core::{
    api::owner::Tenancy,
    batches::signals::{BatchSignals, SignalSource as _},
    files::{
        contracts::{FilePurpose, UploadPurpose},
        model::{FileInfo, FileUploadMetadata},
        service::{FileService as _, FileServiceError},
    },
    owner::StateOwner,
};
use batch_gateway_postgres::{
    batches::notify::BatchListener,
    migrations::{self, SchemaCheckError},
};
use bytes::Bytes;
use futures::TryStreamExt as _;
use serde::Deserialize;
use serde_yaml::Value;
use testcontainers::{
    ContainerAsync, GenericImage, ImageExt as _,
    core::{IntoContainerPort as _, WaitFor},
    runners::AsyncRunner as _,
};

/// An adapter document: request limits and the shared sections.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    #[serde(default)]
    api: ApiLimits,
    #[serde(flatten)]
    shared: SharedConfig,
}

/// A directory removed when dropped.
struct TempDir(PathBuf);

impl TempDir {
    fn new(name: &str) -> Self {
        let path = std::env::temp_dir().join(format!(
            "batch-gateway-config-{name}-{}",
            std::process::id()
        ));
        if path.exists() {
            std::fs::remove_dir_all(&path).unwrap();
        }
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if self.0.exists() {
            std::fs::remove_dir_all(&self.0).unwrap();
        }
    }
}

async fn postgres() -> (ContainerAsync<GenericImage>, String) {
    let container = GenericImage::new("postgres", "17-alpine")
        .with_exposed_port(5432.tcp())
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_env_var("POSTGRES_PASSWORD", "postgres")
        .start()
        .await
        .unwrap();
    let host = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(5432).await.unwrap();
    (
        container,
        format!("postgres://postgres:postgres@{host}:{port}/postgres"),
    )
}

/// Parse `yaml` with the environment `env` and validate it and the tenancy
/// of an API process.
fn settings(yaml: &str, env: &[(&str, &str)]) -> (SharedSettings, Tenancy) {
    let env: BTreeMap<String, String> = env
        .iter()
        .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
        .collect();
    let lookup = |name: &str| env.get(name).cloned();
    let mut document: Value = serde_yaml::from_str(yaml).unwrap();
    secrets::apply(&mut document, &SHARED_SECRET_OVERRIDES, lookup).unwrap();
    let mut document: Document = serde_yaml::from_value(document).unwrap();
    document.shared.tenancy.proxy_token = secrets::read(PROXY_TOKEN_VARIABLE, lookup).unwrap();
    let settings = document.shared.validate(&document.api).unwrap();
    let tenancy = document
        .shared
        .tenancy
        .validate(&settings.pass_through_headers)
        .unwrap();
    (settings, tenancy)
}

/// Start the services, retrying while the fresh container still refuses
/// connections: the start is refused until the tables are migrated.
async fn start(settings: &SharedSettings) -> ServiceSet {
    let mut started = ServiceSet::start(&settings.services).await;
    for _ in 0..60 {
        if !matches!(started, Err(ServiceSetError::Postgres(_))) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
        started = ServiceSet::start(&settings.services).await;
    }
    let Err(error) = started else {
        panic!("an unmigrated database must be refused");
    };
    assert!(
        matches!(
            error,
            ServiceSetError::Schema(SchemaCheckError::NotMigrated { .. })
        ),
        "{error:?}"
    );
    let db = settings.services.postgres.connect().await.unwrap();
    migrations::apply(&db, &settings.services.tables)
        .await
        .unwrap();
    db.close().await;
    ServiceSet::start(&settings.services).await.unwrap()
}

#[tokio::test]
async fn a_file_round_trips_through_services_built_from_configuration() {
    let (_container, url) = postgres().await;
    let root = TempDir::new("round-trip");
    let yaml = format!(
        "
tenancy: {{header: X-MaaS-Username}}
postgres: {{url: 'postgres://placeholder/db', ssl_mode: disable, acquire_timeout: 5}}
store: {{filesystem: {{root: '{}'}}}}
files: {{table: config_files, max_file_bytes: 1024}}
batches: {{table: config_batches}}
sealing: {{enabled: false}}
",
        root.0.display()
    );
    let (settings, tenancy) = settings(
        &yaml,
        &[
            ("BATCH_GATEWAY_POSTGRES_URL", &url),
            ("BATCH_GATEWAY_PROXY_TOKEN", "proxy-token"),
        ],
    );
    let services = start(&settings).await;
    assert!(root.0.is_dir(), "the filesystem store creates its root");

    let owner = tenancy
        .resolve(&[
            ("x-maas-username", b"acme".as_slice()),
            ("x-gateway-token", b"proxy-token".as_slice()),
        ])
        .unwrap();
    let content = b"{\"custom_id\":\"1\"}\n";
    let mut session = services
        .files
        .begin_upload(&owner, "input.jsonl".to_owned(), None)
        .await
        .unwrap();
    session
        .write_chunk(Bytes::from_static(content))
        .await
        .unwrap();
    let info = session
        .finish(FileUploadMetadata {
            purpose: UploadPurpose::Batch,
            expires_after: None,
        })
        .await
        .unwrap();
    assert!(
        info.id.as_str().starts_with("file-"),
        "{}",
        info.id.as_str()
    );
    assert_eq!(info.bytes, 18);
    assert_eq!(info.purpose, FilePurpose::Batch);

    let download = services.files.content(&owner, &info.id).await.unwrap();
    assert_eq!(download.info, info);
    let chunks: Vec<Bytes> = download.content.try_collect().await.unwrap();
    assert_eq!(chunks.concat(), content);

    let sealer = settings.services.sealing.build().unwrap();
    let api = services.api(sealer).unwrap();
    let retrieved = api.retrieve_file(&owner, info.id.as_str()).await;
    assert_eq!(retrieved.status, 200);
    let other = tenancy
        .resolve(&[
            ("x-maas-username", b"other".as_slice()),
            ("x-gateway-token", b"proxy-token".as_slice()),
        ])
        .unwrap();
    assert_eq!(
        api.retrieve_file(&other, info.id.as_str()).await.status,
        404
    );
    assert_eq!(api.list_batches(&owner, None).await.status, 200);

    let folder = root
        .0
        .join("t-822b33ad87c148a0a20a5ba7cd5ebcaa68d36a18e7aad165554903f52ca82");
    let stored: Vec<_> = std::fs::read_dir(folder)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            (
                entry.file_name().into_string().unwrap(),
                entry.metadata().unwrap().len(),
            )
        })
        .collect();
    assert_eq!(
        stored,
        [(format!("{}.jsonl", info.id), 18)],
        "one object in the tenant's folder holds the upload"
    );
    services.db.close().await;
}

#[tokio::test]
async fn an_unreachable_database_fails_the_start() {
    let root = TempDir::new("unreachable");
    let (settings, _tenancy) = settings(
        &format!(
            "postgres: {{url: 'postgres://u:secret@127.0.0.1:1/db', ssl_mode: disable, acquire_timeout: 1}}\nstore: {{filesystem: {{root: '{}'}}}}\n",
            root.0.display()
        ),
        &[("BATCH_GATEWAY_PROXY_TOKEN", "proxy-token")],
    );
    let Err(error) = ServiceSet::start(&settings.services).await else {
        panic!("the start must fail");
    };
    assert!(matches!(error, ServiceSetError::Postgres(_)), "{error:?}");
    let message = format!("{error:?}");
    assert!(!message.contains("secret"), "{message}");
}

/// Upload `content` as a batch input through `services`, returning the
/// upload result.
async fn upload(
    services: &ServiceSet,
    owner: &StateOwner,
    content: &'static [u8],
) -> Result<FileInfo, FileServiceError> {
    let mut session = services
        .files
        .begin_upload(owner, "input.jsonl".to_owned(), None)
        .await?;
    session.write_chunk(Bytes::from_static(content)).await?;
    session
        .finish(FileUploadMetadata {
            purpose: UploadPurpose::Batch,
            expires_after: None,
        })
        .await
}

/// Whether a creation hint reaches `signals` within a short wait after
/// `create` runs.
async fn hinted(signals: &BatchSignals, create: impl Future<Output = u16>) -> bool {
    let mut created = signals.subscribe_created();
    created.mark_seen();
    assert_eq!(create.await, 200);
    tokio::time::timeout(Duration::from_millis(700), created.wait())
        .await
        .is_ok()
}

#[tokio::test]
async fn compat_go_builds_services_without_quota_or_notifications_unless_set() {
    let (_container, url) = postgres().await;
    let root = TempDir::new("compat");
    let yaml = |files: &str, batches: &str| {
        format!(
            "
compat: go
postgres: {{url: 'postgres://placeholder/db', ssl_mode: disable, acquire_timeout: 5}}
store: {{filesystem: {{root: '{}'}}}}
files: {{table: compat_files, tenant_quota_bytes: 4{files}}}
batches: {{table: compat_batches{batches}}}
sealing: {{enabled: false}}
",
            root.0.display(),
        )
    };
    let env = [
        ("BATCH_GATEWAY_POSTGRES_URL", url.as_str()),
        ("BATCH_GATEWAY_PROXY_TOKEN", "proxy-token"),
    ];
    let (preset, tenancy) = settings(&yaml("", ""), &env);
    assert!(!preset.compat_options.enforce_tenant_quota);
    assert!(!preset.compat_options.batch_notifications);
    let services = start(&preset).await;
    let owner = tenancy
        .resolve(&[
            ("x-maas-username", b"acme".as_slice()),
            ("x-gateway-token", b"proxy-token".as_slice()),
        ])
        .unwrap();
    let content =
        b"{\"custom_id\":\"1\",\"method\":\"POST\",\"url\":\"/v1/chat/completions\",\"body\":{}}\n";
    let input = upload(&services, &owner, content).await.unwrap();
    assert_eq!(
        input.bytes,
        u64::try_from(content.len()).unwrap(),
        "past the 4-byte tenant limit"
    );
    let signals = BatchSignals::new();
    let listener =
        BatchListener::start(&services.db.pool().connect_options(), signals.clone()).await;
    let mut connected = listener.connected();
    tokio::time::timeout(Duration::from_secs(10), connected.wait_for(|now| *now))
        .await
        .unwrap()
        .unwrap();
    let body = format!(
        "{{\"input_file_id\":\"{}\",\"endpoint\":\"/v1/chat/completions\",\"completion_window\":\"24h\"}}",
        input.id
    );
    let api = services
        .api(preset.services.sealing.build().unwrap())
        .unwrap();
    assert!(
        !hinted(&signals, async {
            api.create_batch(&owner, body.as_bytes(), &[], None)
                .await
                .status
        })
        .await,
        "compat go sends no NOTIFY on create"
    );

    let (explicit, _tenancy) = settings(
        &yaml(", enforce_tenant_quota: true", ", notifications: true"),
        &env,
    );
    assert!(explicit.compat_options.enforce_tenant_quota);
    assert!(explicit.compat_options.batch_notifications);
    let overridden = ServiceSet::start(&explicit.services).await.unwrap();
    assert!(matches!(
        upload(&overridden, &owner, content).await,
        Err(FileServiceError::QuotaExceeded)
    ));
    let api = overridden
        .api(explicit.services.sealing.build().unwrap())
        .unwrap();
    assert!(
        hinted(&signals, async {
            api.create_batch(&owner, body.as_bytes(), &[], None)
                .await
                .status
        })
        .await,
        "an explicit batches.notifications: true notifies under compat go"
    );
    listener.close().await;
    overridden.db.close().await;
    services.db.close().await;
}
