//! The llm-d-async producers of a worker: one per request queue, all
//! receiving from the same result route.

use std::{sync::Arc, time::Duration};

use llm_d_async_producer::{
    clock::{OpensslTokens, SystemClock},
    producer::Producer,
    redis_sortedset::{self, RedisConfig, RedisProducer},
    sql::{self, SqlConfig, SqlProducer},
    wire::QueueName,
};

use crate::config::{ConfigError, TransportConfig};

/// Opening a producer failed.
#[derive(Debug, thiserror::Error)]
pub enum TransportError {
    /// The transport configuration is unusable.
    #[error("invalid transport configuration")]
    Config(#[from] ConfigError),
    /// A Redis producer could not be opened.
    #[error("open redis producer")]
    Redis(#[from] redis_sortedset::OpenError),
    /// A Postgres producer could not be opened.
    #[error("open sql producer")]
    Sql(#[from] sql::OpenError),
}

/// The producers of a worker.
#[derive(Clone)]
pub(crate) struct Transports {
    /// Producer of each request queue, in router queue order.
    queues: Vec<Arc<dyn Producer>>,
    /// Producer used to receive, cancel and acknowledge.
    results: Arc<dyn Producer>,
}

impl std::fmt::Debug for Transports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transports")
            .field("queues", &self.queues.len())
            .finish_non_exhaustive()
    }
}

/// A queue name, rejecting the empty string.
fn queue(name: &str) -> Result<QueueName, ConfigError> {
    QueueName::new(name).map_err(|_empty| ConfigError::EmptyQueue)
}

impl Transports {
    /// Open one producer per queue in `queues`.
    pub(crate) async fn open(
        config: &TransportConfig,
        queues: &[String],
    ) -> Result<Self, TransportError> {
        let mut producers: Vec<Arc<dyn Producer>> = Vec::with_capacity(queues.len());
        for name in queues {
            let producer: Arc<dyn Producer> = match config {
                TransportConfig::Redis(redis) => {
                    let mut settings =
                        RedisConfig::new(redis.url.expose(), queue(&redis.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(redis.result_lease_ms);
                    settings.reclaim_interval = Duration::from_millis(redis.reclaim_interval_ms);
                    settings.response_timeout = Duration::from_millis(redis.response_timeout_ms);
                    Arc::new(
                        RedisProducer::open(
                            settings,
                            Arc::new(SystemClock),
                            Arc::new(OpensslTokens),
                        )
                        .await?,
                    )
                }
                TransportConfig::Sql(postgres) => {
                    let mut settings =
                        SqlConfig::new(postgres.url.expose(), queue(&postgres.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(postgres.result_lease_ms);
                    settings.poll_interval = Duration::from_millis(postgres.poll_interval_ms);
                    settings.max_connections = postgres.max_connections;
                    Arc::new(
                        SqlProducer::open(settings, Arc::new(SystemClock), Arc::new(OpensslTokens))
                            .await?,
                    )
                }
            };
            producers.push(producer);
        }
        let results = producers.first().cloned().ok_or(ConfigError::NoRoutes)?;
        Ok(Self {
            queues: producers,
            results,
        })
    }

    /// The producer of queue `index`.
    pub(crate) fn queue(&self, index: usize) -> Option<&Arc<dyn Producer>> {
        self.queues.get(index)
    }

    /// The producer that receives, cancels and acknowledges.
    pub(crate) fn results(&self) -> &Arc<dyn Producer> {
        &self.results
    }

    /// Close every producer.
    pub(crate) async fn close(&self) {
        for producer in &self.queues {
            if let Err(error) = producer.close().await {
                tracing::warn!(error = %error, "closing llm-d-async producer failed");
            }
        }
    }
}
