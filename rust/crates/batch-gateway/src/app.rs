//! Role startup, the shared services, and bounded graceful shutdown.

use std::{
    collections::BTreeSet,
    future::{Future, IntoFuture as _},
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::Router;
use batch_gateway_core::{
    api::service::{Api, ApiSettingsError},
    batches::service::default::DefaultBatchService,
    files::{
        service::default::{DefaultFileService, FileServiceConfigError},
        store::{
            FileStore,
            cloud::CloudStoreError,
            object_store_adapter::{LocalStoreError, ObjectStoreFileStore},
        },
    },
    ids::{OpensslRandom, RandomSource},
    sealing::{Sealer, SealingConfigError},
};
use batch_gateway_postgres::{
    batches::{PostgresBatchCatalog, schema as batch_schema},
    files::{FileCatalogInitError, PostgresFileCatalog, schema as file_schema},
    pool::{Database, PoolError},
    schema::SchemaError,
};
use tokio::{
    net::TcpListener,
    task::{JoinHandle, JoinSet},
};

use crate::{
    config::{Config, Role, StoreConfig, Validated},
    gc::{FileSweep, Gc},
    http::{self, ApiState},
    metrics::{Metrics, MetricsError},
    observability::{self, ObservabilityState},
    shutdown::{Shutdown, ShutdownTrigger},
};

/// The process could not start.
#[derive(Debug, thiserror::Error)]
pub enum StartupError {
    /// The worker role is configured but this binary cannot run it.
    #[error("worker role is not available in this build")]
    WorkerUnavailable,
    /// The pass-through header sealer could not be built.
    #[error("configure sealing")]
    Sealing(#[source] SealingConfigError),
    /// The metrics registry could not be built.
    #[error("set up metrics")]
    Metrics(#[source] MetricsError),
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
    /// A listener could not be bound.
    #[error("bind the {listener} listener on {address}")]
    Bind {
        /// Which listener.
        listener: &'static str,
        /// The configured address.
        address: SocketAddr,
        /// Why binding failed.
        #[source]
        source: std::io::Error,
    },
}

/// The process failed while running or stopping.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// A listener failed.
    #[error("{listener} listener failed")]
    Serve {
        /// Which listener.
        listener: &'static str,
        /// The failure.
        #[source]
        source: std::io::Error,
    },
    /// In-flight requests did not finish within the shutdown timeout.
    #[error("{listener} listener did not drain within the shutdown timeout")]
    DrainTimedOut {
        /// Which listener.
        listener: &'static str,
    },
    /// A role task stopped before shutdown was requested.
    #[error("{task} stopped unexpectedly")]
    Exited {
        /// Which task.
        task: &'static str,
    },
    /// A role task panicked or was cancelled.
    #[error("{task} task failed")]
    Join {
        /// Which task.
        task: &'static str,
        /// The failure.
        #[source]
        source: tokio::task::JoinError,
    },
    /// The shutdown signal handler could not be installed.
    #[error("wait for the shutdown signal")]
    Signal(#[source] std::io::Error),
}

/// Check that this binary can run the configured roles and build the
/// header sealer, without touching the network.
///
/// # Errors
///
/// Returns [`StartupError::WorkerUnavailable`] when the worker role is
/// requested, or [`StartupError::Sealing`] for unusable sealing settings.
pub fn preflight(config: &Config) -> Result<Arc<dyn Sealer>, StartupError> {
    check_roles(&config.roles)?;
    config.sealing.build().map_err(StartupError::Sealing)
}

/// Reject roles this build cannot run.
fn check_roles(roles: &BTreeSet<Role>) -> Result<(), StartupError> {
    if roles.contains(&Role::Worker) {
        return Err(StartupError::WorkerUnavailable);
    }
    Ok(())
}

/// The running roles and their listeners.
pub struct Running {
    /// Bound address of the API listener, when the `api` role runs.
    api_address: Option<SocketAddr>,
    /// Bound address of the observability listener.
    observability_address: SocketAddr,
    /// Starts shutdown of the roles.
    roles_trigger: ShutdownTrigger,
    /// One task per role.
    roles: JoinSet<(&'static str, Result<(), RunError>)>,
    /// Stops the observability listener once the roles have stopped.
    observability_trigger: ShutdownTrigger,
    /// The observability listener.
    observability: JoinHandle<Result<(), RunError>>,
    /// The metadata database, closed last.
    db: Database,
}

/// Connect to Postgres and the byte store, open the catalogs, and start the
/// observability listener and every configured role.
///
/// # Errors
///
/// Returns [`StartupError`] for the first step that fails.
pub async fn start(config: &Config, validated: Validated) -> Result<Running, StartupError> {
    let sealer = preflight(config)?;
    let metrics = Metrics::new().map_err(StartupError::Metrics)?;
    let random: Arc<dyn RandomSource> = Arc::new(OpensslRandom);
    let db = config
        .postgres
        .connect()
        .await
        .map_err(StartupError::Postgres)?;
    let store = open_store(&config.store, &validated)?;
    let file_catalog = PostgresFileCatalog::new(
        db.clone(),
        validated.files_table.clone(),
        config.files.tenant_quota_bytes,
        store.identity(),
    )
    .await
    .map_err(StartupError::FileCatalog)?;
    let batch_catalog = PostgresBatchCatalog::new(db.clone(), validated.batches_table.clone())
        .await
        .map_err(StartupError::BatchCatalog)?;
    let files = Arc::new(
        DefaultFileService::new(
            Arc::new(file_catalog),
            store,
            Arc::clone(&random),
            validated.file_service,
        )
        .map_err(StartupError::FileService)?,
    );
    let batches = Arc::new(DefaultBatchService::new(
        Arc::new(batch_catalog),
        files.clone(),
        Arc::clone(&random),
        sealer,
        validated.batch_service.clone(),
    ));

    let (roles_trigger, shutdown) = ShutdownTrigger::new();
    let (observability_trigger, observability_shutdown) = ShutdownTrigger::new();
    let mut roles = JoinSet::new();
    let grace = config.api.shutdown_timeout;

    let observability_listener = bind("observability", config.observability.listen).await?;
    let observability_address = local_address(
        "observability",
        &observability_listener,
        config.observability.listen,
    )?;
    let observability_router = observability::router(ObservabilityState {
        metrics: metrics.clone(),
        db: db.clone(),
        version_tables: vec![
            file_schema::version_table(&validated.files_table),
            batch_schema::version_table(&validated.batches_table),
        ],
        readiness_timeout: config.observability.readiness_timeout,
        shutdown: shutdown.clone(),
    });

    let mut api_address = None;
    if config.roles.contains(&Role::Api) {
        let api =
            Api::new(files.clone(), batches, validated.api.clone()).map_err(StartupError::Api)?;
        let listener = bind("api", config.api.listen).await?;
        api_address = Some(local_address("api", &listener, config.api.listen)?);
        let router = http::router(ApiState {
            api: Arc::new(api),
            tenancy: Arc::new(validated.tenancy.clone()),
            metrics: metrics.clone(),
            request_timeout: config.api.request_timeout,
            max_json_body_bytes: config.api.max_json_body_bytes,
            upload_body_limit: validated.upload_body_limit,
            random,
        });
        let shutdown = shutdown.clone();
        roles.spawn(async move { ("api", serve("api", listener, router, shutdown, grace).await) });
    }
    if config.roles.contains(&Role::Gc) {
        let mut gc = Gc::new(config.gc.interval, metrics.clone());
        gc.register(Box::new(FileSweep(files)));
        let shutdown = shutdown.clone();
        roles.spawn(async move {
            gc.run(shutdown).await;
            ("gc", Ok(()))
        });
    }
    let observability = tokio::spawn(serve(
        "observability",
        observability_listener,
        observability_router,
        observability_shutdown,
        grace,
    ));
    tracing::info!(
        roles = ?config.roles.iter().map(|role| role.as_str()).collect::<Vec<_>>(),
        api = ?api_address,
        observability = %observability_address,
        "batch-gateway started"
    );
    Ok(Running {
        api_address,
        observability_address,
        roles_trigger,
        roles,
        observability_trigger,
        observability,
        db,
    })
}

impl Running {
    /// Bound address of the API listener, when the `api` role runs.
    #[must_use]
    pub const fn api_address(&self) -> Option<SocketAddr> {
        self.api_address
    }

    /// Bound address of the observability listener.
    #[must_use]
    pub const fn observability_address(&self) -> SocketAddr {
        self.observability_address
    }

    /// Run until `signal` resolves or a task stops, then shut down: the
    /// roles stop first, with listeners draining in-flight requests within
    /// the shutdown timeout while `/ready` reports not ready, then the
    /// observability listener stops.
    ///
    /// # Errors
    ///
    /// Returns the first [`RunError`] of a task, or
    /// [`RunError::Signal`] if waiting for `signal` failed.
    pub async fn run_until(
        mut self,
        signal: impl Future<Output = std::io::Result<()>>,
    ) -> Result<(), RunError> {
        let mut errors = Vec::new();
        let mut observability_done = false;
        tokio::select! {
            result = signal => {
                if let Err(error) = result {
                    errors.push(RunError::Signal(error));
                }
            }
            Some(joined) = self.roles.join_next() => {
                errors.push(role_outcome(joined).map_or_else(|error| error, |task| RunError::Exited { task }));
            }
            joined = &mut self.observability => {
                observability_done = true;
                errors.push(listener_outcome(joined).map_or_else(|error| error, |()| RunError::Exited { task: "observability" }));
            }
        }
        tracing::info!("shutting down");
        self.roles_trigger.trigger();
        while let Some(joined) = self.roles.join_next().await {
            errors.extend(role_outcome(joined).err());
        }
        self.observability_trigger.trigger();
        if !observability_done {
            errors.extend(listener_outcome(self.observability.await).err());
        }
        self.db.close().await;
        for error in &errors {
            tracing::error!(error = %error, "task failed");
        }
        tracing::info!("batch-gateway stopped");
        errors.into_iter().next().map_or(Ok(()), Err)
    }

    /// Shut down now and wait for every task.
    ///
    /// # Errors
    ///
    /// Returns the first [`RunError`] of a task.
    pub async fn shutdown(self) -> Result<(), RunError> {
        self.run_until(async { Ok(()) }).await
    }
}

/// The name of a role task that stopped cleanly, or its error.
fn role_outcome(
    joined: Result<(&'static str, Result<(), RunError>), tokio::task::JoinError>,
) -> Result<&'static str, RunError> {
    match joined {
        Ok((task, result)) => result.map(|()| task),
        Err(source) => Err(RunError::Join {
            task: "role",
            source,
        }),
    }
}

/// The error of the stopped observability listener, if any.
fn listener_outcome(
    joined: Result<Result<(), RunError>, tokio::task::JoinError>,
) -> Result<(), RunError> {
    joined.unwrap_or_else(|source| {
        Err(RunError::Join {
            task: "observability",
            source,
        })
    })
}

/// Open the configured byte store.
fn open_store(
    store: &StoreConfig,
    validated: &Validated,
) -> Result<Arc<dyn FileStore>, StartupError> {
    Ok(match store {
        StoreConfig::Filesystem(local) => {
            let stale_after = validated
                .file_service
                .stale_write_after()
                .map_err(StartupError::FileService)?;
            Arc::new(
                ObjectStoreFileStore::local(&local.root, stale_after)
                    .map_err(StartupError::LocalStore)?,
            )
        }
        StoreConfig::S3(settings) => Arc::new(settings.build().map_err(StartupError::CloudStore)?),
        StoreConfig::Gcs(settings) => Arc::new(settings.build().map_err(StartupError::CloudStore)?),
    })
}

/// Bind a listener.
async fn bind(listener: &'static str, address: SocketAddr) -> Result<TcpListener, StartupError> {
    TcpListener::bind(address)
        .await
        .map_err(|source| StartupError::Bind {
            listener,
            address,
            source,
        })
}

/// The bound address of a listener.
fn local_address(
    listener: &'static str,
    bound: &TcpListener,
    address: SocketAddr,
) -> Result<SocketAddr, StartupError> {
    bound.local_addr().map_err(|source| StartupError::Bind {
        listener,
        address,
        source,
    })
}

/// Serve `router` until shutdown, then drain in-flight requests for at most
/// `grace`.
async fn serve(
    listener_name: &'static str,
    listener: TcpListener,
    router: Router,
    shutdown: Shutdown,
    grace: Duration,
) -> Result<(), RunError> {
    let mut drain = shutdown.clone();
    let server = axum::serve(listener, router)
        .with_graceful_shutdown(async move { drain.signalled().await })
        .into_future();
    let mut deadline_shutdown = shutdown;
    let deadline = async move {
        deadline_shutdown.signalled().await;
        tokio::time::sleep(grace).await;
    };
    tokio::select! {
        result = server => result.map_err(|source| RunError::Serve {
            listener: listener_name,
            source,
        }),
        () = deadline => Err(RunError::DrainTimedOut {
            listener: listener_name,
        }),
    }
}
