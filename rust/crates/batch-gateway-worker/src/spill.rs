//! Per-batch objects in the byte store: response bodies too large for the
//! ledger, under `<prefix>/<batch id>/<request id>/<random>`, and the copy
//! of the batch's input file the worker reads, under
//! `<prefix>/<batch id>/input`.

use std::{ops::Range, sync::Arc};

use batch_gateway_core::{
    batches::{
        ledger::{BatchRequestId, LineSpan},
        model::BatchId,
    },
    files::{model::FileStream, service::FileServiceError, store::FileStoreError},
    ids::{RandomError, RandomSource, random_token},
};
use bytes::Bytes;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, future::BoxFuture};
use object_store::{ObjectStore, ObjectStoreExt as _, PutPayload, path::Path};

use crate::config::ConfigError;

/// Name of the input copy in a batch's directory.
const INPUT_OBJECT: &str = "input";

/// Spans closer than this many bytes are read in one range request.
const SPAN_MERGE_GAP: u64 = 1024;

/// Most bytes one merged range request reads.
const SPAN_MERGE_MAX: u64 = 8 * 1024 * 1024;

/// Range requests in flight at once.
const SPAN_READ_CONCURRENCY: usize = 8;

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

    /// The key of `batch`'s input copy.
    pub(crate) fn input_key(&self, batch: &BatchId) -> String {
        self.batch_dir(batch).join(INPUT_OBJECT).to_string()
    }

    /// Whether `batch` has an input copy.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] when the store fails.
    pub(crate) async fn has_input(&self, batch: &BatchId) -> Result<bool, SpillError> {
        match self
            .store
            .head(&self.batch_dir(batch).join(INPUT_OBJECT))
            .await
        {
            Ok(_) => Ok(true),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Stream `batch`'s input copy.
    ///
    /// # Errors
    ///
    /// Returns [`FileServiceError::NotFound`] without a copy, or
    /// [`FileServiceError::Store`] when the store fails.
    pub(crate) async fn read_input(
        &self,
        batch: &BatchId,
    ) -> Result<FileStream<FileServiceError>, FileServiceError> {
        let store_error = |error| FileServiceError::Store(FileStoreError::ObjectStore(error));
        match self
            .store
            .get(&self.batch_dir(batch).join(INPUT_OBJECT))
            .await
        {
            Ok(result) => Ok(result.into_stream().map_err(store_error).boxed()),
            Err(object_store::Error::NotFound { .. }) => Err(FileServiceError::NotFound),
            Err(error) => Err(store_error(error)),
        }
    }

    /// The bytes of each of `spans` in `batch`'s input copy, in order;
    /// `None` for every span without a copy, and for a span past its end.
    ///
    /// Spans less than [`SPAN_MERGE_GAP`] apart are read in one range
    /// request of at most [`SPAN_MERGE_MAX`] bytes, with
    /// [`SPAN_READ_CONCURRENCY`] requests at a time.
    ///
    /// # Errors
    ///
    /// Returns [`SpillError`] when a read fails.
    pub(crate) async fn read_spans(
        &self,
        batch: &BatchId,
        spans: &[LineSpan],
    ) -> Result<Vec<Option<Bytes>>, SpillError> {
        let path = self.batch_dir(batch).join(INPUT_OBJECT);
        let reads = merged_ranges(spans);
        let requests: Vec<BoxFuture<'static, Result<Option<Bytes>, SpillError>>> = reads
            .iter()
            .map(|read| {
                let (store, path, range) =
                    (Arc::clone(&self.store), path.clone(), read.range.clone());
                async move {
                    match store.get_range(&path, range).await {
                        Ok(bytes) => Ok(Some(bytes)),
                        Err(object_store::Error::NotFound { .. }) => Ok(None),
                        Err(error) => Err(SpillError::Store(error)),
                    }
                }
                .boxed()
            })
            .collect();
        let fetched: Vec<Option<Bytes>> = futures::stream::iter(requests)
            .buffered(SPAN_READ_CONCURRENCY)
            .try_collect()
            .await?;
        let mut out = vec![None; spans.len()];
        for (read, bytes) in reads.iter().zip(fetched) {
            let Some(bytes) = bytes else { continue };
            for &index in &read.spans {
                let (Some(span), Some(slot)) = (spans.get(index), out.get_mut(index)) else {
                    continue;
                };
                let start = span.offset.saturating_sub(read.range.start);
                let end = start.saturating_add(span.length);
                if let (Ok(start), Ok(end)) = (usize::try_from(start), usize::try_from(end))
                    && end <= bytes.len()
                {
                    *slot = Some(bytes.slice(start..end));
                }
            }
        }
        Ok(out)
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

/// One range request and the spans it covers, by index.
#[derive(Debug, Eq, PartialEq)]
struct MergedRead {
    /// Bytes to read.
    range: Range<u64>,
    /// Indexes of the spans inside `range`.
    spans: Vec<usize>,
}

/// The range requests that read `spans`: sorted by offset, with neighbours
/// less than [`SPAN_MERGE_GAP`] apart merged up to [`SPAN_MERGE_MAX`] bytes.
fn merged_ranges(spans: &[LineSpan]) -> Vec<MergedRead> {
    let mut order: Vec<usize> = (0..spans.len()).collect();
    order.sort_by_key(|&index| spans.get(index).map(|span| span.offset));
    let mut reads: Vec<MergedRead> = Vec::new();
    for index in order {
        let Some(span) = spans.get(index) else {
            continue;
        };
        let range = span.offset..span.end();
        if let Some(read) = reads.last_mut()
            && range.start <= read.range.end.saturating_add(SPAN_MERGE_GAP)
            && range
                .end
                .max(read.range.end)
                .saturating_sub(read.range.start)
                <= SPAN_MERGE_MAX
        {
            read.range.end = read.range.end.max(range.end);
            read.spans.push(index);
        } else {
            reads.push(MergedRead {
                range,
                spans: vec![index],
            });
        }
    }
    reads
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use batch_gateway_core::{
        batches::{ledger::BatchRequestId, model::BatchId},
        ids::OpensslRandom,
    };
    use bytes::Bytes;
    use futures::StreamExt as _;
    use object_store::{ObjectStore, ObjectStoreExt as _, memory::InMemory};

    use batch_gateway_core::batches::ledger::LineSpan;

    use crate::spill::{
        MergedRead, SPAN_MERGE_GAP, SPAN_MERGE_MAX, SpillError, SpillStore, merged_ranges,
    };

    fn span(offset: u64, length: u64) -> LineSpan {
        LineSpan { offset, length }
    }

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

    #[test]
    fn near_spans_are_merged_in_offset_order() {
        let far = 16 + 2 * SPAN_MERGE_GAP;
        let spans = [
            span(far + 100, 10),
            span(0, 10),
            span(10 + SPAN_MERGE_GAP, 5),
            span(far, 5),
            span(20, 0),
        ];
        assert_eq!(
            merged_ranges(&spans),
            [
                MergedRead {
                    range: 0..15 + SPAN_MERGE_GAP,
                    spans: vec![1, 4, 2],
                },
                MergedRead {
                    range: far..far + 110,
                    spans: vec![3, 0],
                },
            ]
        );
        let big = [span(0, SPAN_MERGE_MAX), span(SPAN_MERGE_MAX, 1)];
        assert_eq!(merged_ranges(&big).len(), 2, "merged reads stay bounded");
        assert!(merged_ranges(&[]).is_empty());
    }

    #[tokio::test]
    async fn input_spans_are_read_from_the_copy() {
        let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let spill = SpillStore::new(Arc::clone(&store), "spill").unwrap();
        let a = batch('a');
        assert!(!spill.has_input(&a).await.unwrap());
        assert_eq!(
            spill.read_spans(&a, &[span(0, 1)]).await.unwrap(),
            [None],
            "no copy reads as missing lines"
        );
        assert!(spill.read_input(&a).await.is_err());
        let text = "first\nsecond line\n\nthird\n";
        store
            .put(
                &spill.input_key(&a).as_str().into(),
                Bytes::from_static(text.as_bytes()).into(),
            )
            .await
            .unwrap();
        assert_eq!(spill.input_key(&a), format!("spill/{a}/input"));
        assert!(spill.has_input(&a).await.unwrap());
        let read = spill
            .read_spans(&a, &[span(19, 5), span(0, 5), span(6, 11), span(25, 9)])
            .await
            .unwrap();
        assert_eq!(
            read,
            [
                Some(Bytes::from_static(b"third")),
                Some(Bytes::from_static(b"first")),
                Some(Bytes::from_static(b"second line")),
                None,
            ]
        );
        let streamed: Vec<Bytes> = spill
            .read_input(&a)
            .await
            .unwrap()
            .map(Result::unwrap)
            .collect()
            .await;
        assert_eq!(streamed.concat(), text.as_bytes());
        assert_eq!(
            spill.delete_batch(&a).await.unwrap(),
            1,
            "the copy goes with the batch"
        );
    }
}
