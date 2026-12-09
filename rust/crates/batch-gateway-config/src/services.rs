//! [`ServiceSet`]: the Postgres pool, byte store, catalogs and services
//! both adapters serve, built from validated [`ServiceSettings`].

use std::sync::Arc;

use batch_gateway_core::{
    api::service::{Api, ApiSettings, ApiSettingsError},
    batches::service::default::{BatchServiceConfig, DefaultBatchService},
    files::{
        service::default::{DefaultFileService, FileServiceConfig, FileServiceConfigError},
        store::{
            FileStore,
            cloud::CloudStoreError,
            object_store_adapter::{LocalStoreError, ObjectStoreFileStore},
        },
    },
    ids::{OpensslRandom, RandomSource},
    sealing::Sealer,
};
use batch_gateway_postgres::{
    batches::PostgresBatchCatalog,
    files::{FileCatalogInitError, PostgresFileCatalog},
    pool::{Database, PoolError},
    schema::SchemaError,
};

use crate::sections::{ServiceSettings, StoreConfig};

/// The services could not be built.
#[derive(Debug, thiserror::Error)]
pub enum ServiceSetError {
    /// Postgres could not be reached.
    #[error("connect to postgres")]
    Postgres(#[source] PoolError),
    /// The local byte store could not be opened.
    #[error("open the filesystem store")]
    LocalStore(#[source] LocalStoreError),
    /// The cloud byte store could not be built.
    #[error("build the object store client")]
    CloudStore(#[source] CloudStoreError),
    /// The file catalog could not be opened.
    #[error("open the file catalog")]
    FileCatalog(#[source] FileCatalogInitError),
    /// The batch catalog could not be opened.
    #[error("open the batch catalog")]
    BatchCatalog(#[source] SchemaError),
    /// The Files service settings are invalid.
    #[error("configure the files service")]
    FileService(#[source] FileServiceConfigError),
    /// The API settings are invalid.
    #[error("configure the API")]
    Api(#[source] ApiSettingsError),
}

/// A connected Postgres pool, the byte store, the initialized file and
/// batch catalogs, and the Files service.
pub struct ServiceSet {
    /// The metadata database.
    pub db: Database,
    /// The byte store of file contents.
    pub store: Arc<ObjectStoreFileStore>,
    /// Source of identifiers.
    pub random: Arc<dyn RandomSource>,
    /// The Files service.
    pub files: Arc<DefaultFileService>,
    /// The batch catalog.
    pub batch_catalog: Arc<PostgresBatchCatalog>,
    /// The file catalog behind [`Self::files`].
    file_catalog: Arc<PostgresFileCatalog>,
    /// Limits of [`Self::files`].
    file_service: FileServiceConfig,
    /// Batch service limits.
    batch_service: BatchServiceConfig,
    /// HTTP semantics settings.
    api: ApiSettings,
}

impl ServiceSet {
    /// Connect to Postgres, open the byte store and the catalogs, applying
    /// their schemas, and build the Files service.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError`] for the first step that fails.
    pub async fn start(settings: &ServiceSettings) -> Result<Self, ServiceSetError> {
        let random: Arc<dyn RandomSource> = Arc::new(OpensslRandom);
        let db = settings
            .postgres
            .connect()
            .await
            .map_err(ServiceSetError::Postgres)?;
        let store = Arc::new(open_store(settings)?);
        let file_catalog = PostgresFileCatalog::new(
            db.clone(),
            settings.files_table.clone(),
            settings.tenant_quota_bytes,
            store.identity(),
        )
        .await
        .map_err(ServiceSetError::FileCatalog)?;
        let batch_catalog = PostgresBatchCatalog::new(db.clone(), settings.batches_table.clone())
            .await
            .map_err(ServiceSetError::BatchCatalog)?;
        let file_catalog = Arc::new(file_catalog);
        let files = Arc::new(
            DefaultFileService::new(
                Arc::clone(&file_catalog) as _,
                Arc::clone(&store) as _,
                Arc::clone(&random),
                settings.file_service,
            )
            .map_err(ServiceSetError::FileService)?,
        );
        Ok(Self {
            db,
            store,
            random,
            files,
            batch_catalog: Arc::new(batch_catalog),
            file_catalog,
            file_service: settings.file_service,
            batch_service: settings.batch_service.clone(),
            api: settings.api.clone(),
        })
    }

    /// The Batch service sealing pass-through headers with `sealer`, and
    /// the operations over it and the Files service.
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::Api`] when the API settings are invalid.
    pub fn api(&self, sealer: Arc<dyn Sealer>) -> Result<Api, ServiceSetError> {
        self.api_over(sealer, Arc::clone(&self.files))
    }

    /// [`Self::api`] over `files` instead of [`Self::files`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::Api`] when the API settings are invalid.
    pub fn api_over(
        &self,
        sealer: Arc<dyn Sealer>,
        files: Arc<DefaultFileService>,
    ) -> Result<Api, ServiceSetError> {
        let batches = Arc::new(DefaultBatchService::new(
            Arc::clone(&self.batch_catalog) as _,
            Arc::clone(&files) as _,
            Arc::clone(&self.random),
            sealer,
            self.batch_service.clone(),
        ));
        Api::new(files as _, batches, self.api.clone()).map_err(ServiceSetError::Api)
    }

    /// A Files service over the file catalog of [`Self::files`] that keeps
    /// contents in `store`, a store layered over [`Self::store`].
    ///
    /// # Errors
    ///
    /// Returns [`ServiceSetError::FileService`] when the file service
    /// settings are invalid.
    pub fn files_over(
        &self,
        store: Arc<dyn FileStore>,
    ) -> Result<Arc<DefaultFileService>, ServiceSetError> {
        DefaultFileService::new(
            Arc::clone(&self.file_catalog) as _,
            store,
            Arc::clone(&self.random),
            self.file_service,
        )
        .map(Arc::new)
        .map_err(ServiceSetError::FileService)
    }
}

/// Open the configured byte store.
fn open_store(settings: &ServiceSettings) -> Result<ObjectStoreFileStore, ServiceSetError> {
    match &settings.store {
        StoreConfig::Filesystem(local) => {
            let stale_after = settings
                .file_service
                .stale_write_after()
                .map_err(ServiceSetError::FileService)?;
            ObjectStoreFileStore::local(&local.root, stale_after)
                .map_err(ServiceSetError::LocalStore)
        }
        StoreConfig::S3(s3) => s3.build().map_err(ServiceSetError::CloudStore),
        StoreConfig::Gcs(gcs) => gcs.build().map_err(ServiceSetError::CloudStore),
    }
}
