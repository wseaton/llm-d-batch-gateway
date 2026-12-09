//! The [`Worker`]: claims batches, processes each under a lease with bounded
//! concurrency, and runs the result collectors.

use std::{future::Future, sync::Arc, time::Duration};

use batch_gateway_core::{
    batches::{
        ledger::BatchLedger,
        ownership::{BatchOwnership, WorkerId},
    },
    files::service::FileService,
    ids::{RandomError, RandomSource},
    sealing::Sealer,
};
use object_store::ObjectStore;
use tokio::{sync::watch, task::JoinSet, time::Instant};
use tracing::Instrument as _;

use crate::{
    batch, collector,
    config::{ConfigError, Settings, TransportConfig, WorkerConfig},
    metrics::{Counter, WorkerMetrics},
    routing::Router,
    spill::SpillStore,
    transport::{TransportError, Transports},
};

/// What a worker is built on.
#[derive(Clone)]
pub struct WorkerDeps {
    /// Batch ownership.
    pub ownership: Arc<dyn BatchOwnership>,
    /// The request ledger.
    pub ledger: Arc<dyn BatchLedger>,
    /// Files, for input and output files.
    pub files: Arc<dyn FileService>,
    /// Opens pass-through headers.
    pub sealer: Arc<dyn Sealer>,
    /// Byte store of spilled response bodies.
    pub spill_store: Arc<dyn ObjectStore>,
    /// Source of worker IDs, dispatch tokens and spill keys.
    pub random: Arc<dyn RandomSource>,
}

/// A worker failed to start.
#[derive(Debug, thiserror::Error)]
pub enum WorkerError {
    /// The configuration is unusable.
    #[error("invalid worker configuration")]
    Config(#[from] ConfigError),
    /// A producer could not be opened.
    #[error("could not open the llm-d-async transport")]
    Transport(#[from] TransportError),
    /// The worker ID could not be drawn.
    #[error("could not generate worker identifier")]
    Id(#[from] RandomError),
}

/// Shared state of a running worker.
pub(crate) struct Context {
    /// This worker.
    pub(crate) worker: WorkerId,
    /// Batch ownership.
    pub(crate) ownership: Arc<dyn BatchOwnership>,
    /// The request ledger.
    pub(crate) ledger: Arc<dyn BatchLedger>,
    /// Files.
    pub(crate) files: Arc<dyn FileService>,
    /// Opens pass-through headers.
    pub(crate) sealer: Arc<dyn Sealer>,
    /// Spilled bodies.
    pub(crate) spill: SpillStore,
    /// Randomness.
    pub(crate) random: Arc<dyn RandomSource>,
    /// Producers.
    pub(crate) transports: Transports,
    /// Model routing.
    pub(crate) router: Router,
    /// Timing and limits.
    pub(crate) settings: Settings,
    /// Lease of a received result.
    pub(crate) result_lease: Duration,
    /// Counters.
    pub(crate) metrics: Arc<WorkerMetrics>,
}

/// A batch worker.
pub struct Worker {
    /// Shared state.
    context: Arc<Context>,
}

impl std::fmt::Debug for Worker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Worker")
            .field("worker", &self.context.worker)
            .finish_non_exhaustive()
    }
}

impl Worker {
    /// Validate `config`, draw a worker ID and open the producers.
    ///
    /// # Errors
    ///
    /// Returns [`WorkerError`] for an invalid configuration, an unreachable
    /// transport or a failed random source.
    pub async fn start(config: &WorkerConfig, deps: WorkerDeps) -> Result<Self, WorkerError> {
        let settings = config.settings()?;
        let router = Router::new(&config.routing);
        let spill = SpillStore::new(deps.spill_store, &config.results.spill_prefix)?;
        let result_lease = Duration::from_millis(match &config.transport {
            TransportConfig::Redis(redis) => redis.result_lease_ms,
            TransportConfig::Sql(sql) => sql.result_lease_ms,
        });
        if result_lease.is_zero() {
            return Err(ConfigError::Zero("transport.result_lease_ms").into());
        }
        let transports = Transports::open(&config.transport, router.queues()).await?;
        let worker = WorkerId::generate(deps.random.as_ref())?;
        tracing::info!(worker_id = %worker, queues = router.queues().len(), "batch worker started");
        Ok(Self {
            context: Arc::new(Context {
                worker,
                ownership: deps.ownership,
                ledger: deps.ledger,
                files: deps.files,
                sealer: deps.sealer,
                spill,
                random: deps.random,
                transports,
                router,
                settings,
                result_lease,
                metrics: Arc::new(WorkerMetrics::default()),
            }),
        })
    }

    /// This worker's identifier.
    #[must_use]
    pub fn id(&self) -> &WorkerId {
        &self.context.worker
    }

    /// The worker's counters.
    #[must_use]
    pub fn metrics(&self) -> Arc<WorkerMetrics> {
        Arc::clone(&self.context.metrics)
    }

    /// Process batches until `shutdown` resolves, then release every owned
    /// batch, stop the collectors and close the producers.
    pub async fn run(self, shutdown: impl Future<Output = ()> + Send) {
        let context = self.context;
        let span = tracing::info_span!("batch_worker", worker_id = %context.worker);
        async move {
            let (stop, stopped) = watch::channel(false);
            let mut collectors = JoinSet::new();
            for index in 0..context.settings.collectors {
                collectors.spawn(
                    collector::run(Arc::clone(&context), stopped.clone())
                        .instrument(tracing::info_span!("collector", index)),
                );
            }
            let mut batches = JoinSet::new();
            let mut next_claim = Instant::now();
            let max = context.settings.max_concurrent_batches.get();
            tokio::pin!(shutdown);
            loop {
                let room = max.saturating_sub(batches.len());
                tokio::select! {
                    () = &mut shutdown => break,
                    Some(joined) = batches.join_next(), if !batches.is_empty() => {
                        if let Err(error) = joined {
                            tracing::error!(error = %error, "batch task failed");
                        }
                        context.metrics.set_active(batches.len());
                    }
                    () = tokio::time::sleep_until(next_claim), if room > 0 => {
                        next_claim = Instant::now() + context.settings.claim_interval;
                        claim(&context, room, &mut batches, &stopped).await;
                        context.metrics.set_active(batches.len());
                    }
                }
            }
            stop.send_replace(true);
            while let Some(joined) = batches.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(error = %error, "batch task failed");
                }
            }
            context.metrics.set_active(0);
            while let Some(joined) = collectors.join_next().await {
                if let Err(error) = joined {
                    tracing::error!(error = %error, "collector task failed");
                }
            }
            context.transports.close().await;
            tracing::info!("batch worker stopped");
        }
        .instrument(span)
        .await;
    }
}

/// Claim up to `room` batches and start a task for each.
async fn claim(
    context: &Arc<Context>,
    room: usize,
    batches: &mut JoinSet<()>,
    stopped: &watch::Receiver<bool>,
) {
    let limit = u32::try_from(room).unwrap_or(u32::MAX);
    let claimed = match context
        .ownership
        .claim(&context.worker, context.settings.lease_ttl, limit)
        .await
    {
        Ok(claimed) => claimed,
        Err(error) => {
            tracing::warn!(error = %error, "claiming batches failed");
            return;
        }
    };
    context.metrics.add(
        Counter::BatchesClaimed,
        u64::try_from(claimed.len()).unwrap_or(u64::MAX),
    );
    for owned in claimed {
        let span = tracing::info_span!(
            "batch",
            batch_id = %owned.info.id,
            worker_id = %context.worker,
            epoch = owned.lease.epoch,
        );
        batches.spawn(batch::run(Arc::clone(context), owned, stopped.clone()).instrument(span));
    }
}
