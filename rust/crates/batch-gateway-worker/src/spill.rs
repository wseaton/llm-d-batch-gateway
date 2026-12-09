//! Response bodies too large for the ledger, kept in the byte store under
//! `<prefix>/<batch id>/<request id>/<random>`.

use std::sync::Arc;

use batch_gateway_core::{
    batches::{ledger::BatchRequestId, model::BatchId},
    ids::{RandomError, RandomSource, random_token},
};
use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _};
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, path::Path};

use crate::config::ConfigError;

/// A spill store failure.
#[derive(Debug, thiserror::Error)]
pub enum SpillError {
    /// The byte store failed.
    #[error("spill store failed")]
    Store(#[from] object_store::Error),
    /// Randomness for a key was unavailable.
    #[error("could not generate spill key")]
    Key(#[from] RandomError),
    /// A stored key is not under the spill prefix.
    #[error("spill key outside the spill prefix")]
    ForeignKey,
}

/// `prefix` as a non-empty object path.
pub(crate) fn parse_prefix(prefix: &str) -> Result<Path, ConfigError> {
    let path = Path::parse(prefix).map_err(|_invalid| ConfigError::SpillPrefix)?;
    if path.as_ref().is_empty() {
        return Err(ConfigError::SpillPrefix);
    }
    Ok(path)
}

/// Spilled response bodies.
#[derive(Clone, Debug)]
pub struct SpillStore {
    /// The byte store.
    store: Arc<dyn ObjectStore>,
    /// Root of every spilled body.
    prefix: Path,
}

impl SpillStore {
    /// Spilled bodies under `prefix` in `store`.
    ///
    /// # Errors
    ///
    /// Returns [`ConfigError::SpillPrefix`] for an empty or invalid prefix.
    pub fn new(store: Arc<dyn ObjectStore>, prefix: &str) -> Result<Self, ConfigError> {
        Ok(Self {
            store,
            prefix: parse_prefix(prefix)?,
        })
    }

    /// The directory of a batch's spilled bodies.
    fn batch_dir(&self, batch: &BatchId) -> Path {
        self.prefix.clone().join(batch.as_str())
    }

    /// Store `body` for line `request_id` of `batch` and return its key.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] when the key cannot be drawn or the write
    /// fails.
    pub(crate) async fn put(
        &self,
        batch: &BatchId,
        request_id: &BatchRequestId,
        body: Bytes,
        random: &dyn RandomSource,
    ) -> Result<String, SpillError> {
        let key = self
            .batch_dir(batch)
            .join(request_id.as_str())
            .join(random_token(random)?);
        self.store.put(&key, PutPayload::from_bytes(body)).await?;
        Ok(key.to_string())
    }

    /// The key as a path under the prefix.
    fn path(&self, key: &str) -> Result<Path, SpillError> {
        let path = Path::parse(key).map_err(|_invalid| SpillError::ForeignKey)?;
        if path.prefix_matches(&self.prefix) {
            Ok(path)
        } else {
            Err(SpillError::ForeignKey)
        }
    }

    /// The body stored under `key`.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] for a foreign key or a failed read.
    pub(crate) async fn get(&self, key: &str) -> Result<Bytes, SpillError> {
        Ok(self.store.get(&self.path(key)?).await?.bytes().await?)
    }

    /// Delete the body under `key`; a missing body is not an error.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] for a foreign key or a failed delete.
    pub(crate) async fn delete(&self, key: &str) -> Result<(), SpillError> {
        match self.store.delete(&self.path(key)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }

    /// Delete every spilled body of `batch`, returning how many were
    /// deleted.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] when listing or deleting fails.
    pub(crate) async fn delete_batch(&self, batch: &BatchId) -> Result<u64, SpillError> {
        let dir = self.batch_dir(batch);
        let locations = self
            .store
            .list(Some(&dir))
            .map_ok(|meta| meta.location)
            .boxed();
        let deleted: Vec<Path> = self
            .store
            .delete_stream(locations)
            .try_filter_map(|path| async move { Ok(Some(path)) })
            .try_collect()
            .await?;
        Ok(u64::try_from(deleted.len()).unwrap_or(u64::MAX))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use batch_gateway_core::{
        batches::{ledger::BatchRequestId, model::BatchId},
        ids::OpensslRandom,
    };
    use bytes::Bytes;
    use object_store::{ObjectStore, memory::InMemory};

    use crate::spill::{SpillError, SpillStore};

    fn batch(n: char) -> BatchId {
        format!("batch_{}", n.to_string().repeat(32))
            .parse()
            .unwrap()
    }

    #[test]
    fn prefixes_are_validated() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        assert!(SpillStore::new(Arc::clone(&store), "").is_err());
        assert!(SpillStore::new(Arc::clone(&store), "a//b").is_err());
        assert!(SpillStore::new(store, "a/b").is_ok());
    }

    #[tokio::test]
    async fn bodies_round_trip_and_are_deleted_per_batch() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let spill = SpillStore::new(Arc::clone(&store), "spill").unwrap();
        let (a, b) = (batch('a'), batch('b'));
        let id = BatchRequestId::derive(&a, "x");
        let first = spill
            .put(&a, &id, Bytes::from_static(b"{\"a\":1}"), &OpensslRandom)
            .await
            .unwrap();
        let second = spill
            .put(&a, &id, Bytes::from_static(b"{}"), &OpensslRandom)
            .await
            .unwrap();
        let other = spill
            .put(&b, &id, Bytes::from_static(b"[]"), &OpensslRandom)
            .await
            .unwrap();
        assert_ne!(first, second);
        assert!(first.starts_with(&format!("spill/{a}/{id}/")));
        assert_eq!(spill.get(&first).await.unwrap().as_ref(), b"{\"a\":1}");
        spill.delete(&second).await.unwrap();
        spill.delete(&second).await.unwrap();
        assert!(spill.get(&second).await.is_err());
        assert_eq!(spill.delete_batch(&a).await.unwrap(), 1);
        assert!(spill.get(&first).await.is_err());
        assert_eq!(spill.get(&other).await.unwrap().as_ref(), b"[]");
        assert_eq!(spill.delete_batch(&a).await.unwrap(), 0);
        assert!(matches!(
            spill.get("elsewhere/key").await,
            Err(SpillError::ForeignKey)
        ));
    }
}
