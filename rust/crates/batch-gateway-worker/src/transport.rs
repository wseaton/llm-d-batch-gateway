//! The llm-d-async producers of a worker: one per request queue, all
//! receiving from the same result route.

use std::{num::NonZeroUsize, time::Duration};

use async_trait::async_trait;
use llm_d_async_producer::{
    clock::{OpensslTokens, SystemClock},
    producer::{Depth, Lease, Producer, ProducerError, Received, SubmitOutcome},
    redis_sortedset::{self, RedisConfig, RedisProducer},
    sql::{self, SqlConfig, SqlProducer},
    wire::{QueueName, Request, RequestId},
};
use tokio::sync::watch;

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

/// The producer of one request queue, on the configured transport.
#[derive(Debug)]
pub(crate) enum TransportProducer {
    /// The Redis sorted-set transport.
    Redis(Box<RedisProducer>),
    /// The Postgres transport.
    Sql(SqlProducer),
}

#[async_trait]
impl Producer for TransportProducer {
    async fn submit_many(&self, requests: &[Request]) -> Result<Vec<SubmitOutcome>, ProducerError> {
        match self {
            Self::Redis(producer) => producer.submit_many(requests).await,
            Self::Sql(producer) => producer.submit_many(requests).await,
        }
    }

    async fn cancel(&self, ids: &[RequestId]) -> Result<(), ProducerError> {
        match self {
            Self::Redis(producer) => producer.cancel(ids).await,
            Self::Sql(producer) => producer.cancel(ids).await,
        }
    }

    async fn receive(&self, limit: NonZeroUsize, max_wait: Duration) -> Received {
        match self {
            Self::Redis(producer) => producer.receive(limit, max_wait).await,
            Self::Sql(producer) => producer.receive(limit, max_wait).await,
        }
    }

    async fn renew(&self, lease: &Lease) -> Result<(), ProducerError> {
        match self {
            Self::Redis(producer) => producer.renew(lease).await,
            Self::Sql(producer) => producer.renew(lease).await,
        }
    }

    async fn ack(&self, lease: &Lease) -> Result<(), ProducerError> {
        match self {
            Self::Redis(producer) => producer.ack(lease).await,
            Self::Sql(producer) => producer.ack(lease).await,
        }
    }

    async fn depth(&self) -> Result<Depth, ProducerError> {
        match self {
            Self::Redis(producer) => producer.depth().await,
            Self::Sql(producer) => producer.depth().await,
        }
    }

    async fn close(&self) -> Result<(), ProducerError> {
        match self {
            Self::Redis(producer) => producer.close().await,
            Self::Sql(producer) => producer.close().await,
        }
    }
}

/// The producers of a worker.
pub(crate) struct Transports {
    /// Producer of the first request queue, also used to receive, cancel
    /// and acknowledge.
    results: TransportProducer,
    /// Producers of the other request queues, in router queue order.
    others: Vec<TransportProducer>,
}

impl std::fmt::Debug for Transports {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transports")
            .field("queues", &self.others.len().saturating_add(1))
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
        let mut producers = Vec::with_capacity(queues.len());
        for name in queues {
            let producer = match config {
                TransportConfig::Redis(redis) => {
                    let mut settings =
                        RedisConfig::new(redis.url.expose(), queue(&redis.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(redis.result_lease_ms);
                    settings.reclaim_interval = Duration::from_millis(redis.reclaim_interval_ms);
                    settings.response_timeout = Duration::from_millis(redis.response_timeout_ms);
                    TransportProducer::Redis(Box::new(
                        RedisProducer::open(settings, SystemClock, OpensslTokens).await?,
                    ))
                }
                TransportConfig::Sql(postgres) => {
                    let mut settings =
                        SqlConfig::new(postgres.url.expose(), queue(&postgres.result_queue)?);
                    settings.request_queue = queue(name)?;
                    settings.lease_ttl = Duration::from_millis(postgres.result_lease_ms);
                    settings.poll_interval = Duration::from_millis(postgres.poll_interval_ms);
                    settings.max_connections = postgres.max_connections;
                    settings.result_notifications =
                        postgres.result_notifications && producers.is_empty();
                    TransportProducer::Sql(
                        SqlProducer::open(settings, SystemClock, OpensslTokens).await?,
                    )
                }
            };
            producers.push(producer);
        }
        let mut producers = producers.into_iter();
        let results = producers.next().ok_or(ConfigError::NoRoutes)?;
        Ok(Self {
            results,
            others: producers.collect(),
        })
    }

    /// The producer of queue `index`.
    pub(crate) fn queue(&self, index: usize) -> Option<&TransportProducer> {
        match index.checked_sub(1) {
            None => Some(&self.results),
            Some(other) => self.others.get(other),
        }
    }

    /// The producer that receives, cancels and acknowledges.
    pub(crate) const fn results(&self) -> &TransportProducer {
        &self.results
    }

    /// Whether the result listener has a live session; `None` without
    /// result notifications.
    pub(crate) fn result_listener_connected(&self) -> Option<watch::Receiver<bool>> {
        match &self.results {
            TransportProducer::Redis(_) => None,
            TransportProducer::Sql(producer) => producer.result_listener_connected(),
        }
    }

    /// Close every producer.
    pub(crate) async fn close(&self) {
        for producer in std::iter::once(&self.results).chain(&self.others) {
            if let Err(error) = producer.close().await {
                tracing::warn!(error = %error, "closing llm-d-async producer failed");
            }
        }
    }
}
