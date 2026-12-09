//! A [`FileStore`] that counts its operations in
//! `file_storage_operations_total`, labeled with the role that performs
//! them.

use std::sync::Arc;

use async_trait::async_trait;
use batch_gateway_core::files::{
    model::FileStream,
    store::{FileStore, FileStoreError, FileStoreWriter, StoreIdentity},
};
use bytes::Bytes;

use crate::metrics::{Metrics, StoreComponent, StoreOperation, StoreStatus};

/// Whether `error` is a failure a retry could get past: anything but a
/// missing or existing object, a precondition, an invalid key or a size
/// limit.
fn transient(error: &FileStoreError) -> bool {
    match error {
        FileStoreError::UploadTooLarge | FileStoreError::NotFound | FileStoreError::InvalidKey => {
            false
        }
        FileStoreError::ObjectStore(error) => !matches!(
            error,
            object_store::Error::NotFound { .. }
                | object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. }
                | object_store::Error::NotModified { .. }
                | object_store::Error::InvalidPath { .. }
        ),
        FileStoreError::Io(_) => true,
    }
}

/// Counts the operations of the store it wraps.
pub struct ObservedFileStore {
    /// The store doing the work.
    inner: Arc<dyn FileStore>,
    /// Where operations are counted.
    metrics: Metrics,
    /// The role using this store.
    component: StoreComponent,
}

impl ObservedFileStore {
    /// Count the operations `component` performs on `inner`.
    #[must_use]
    pub fn new(inner: Arc<dyn FileStore>, metrics: Metrics, component: StoreComponent) -> Self {
        Self {
            inner,
            metrics,
            component,
        }
    }

    /// Count `operation`, which failed with `error` or succeeded.
    fn count(&self, operation: StoreOperation, error: Option<&FileStoreError>) {
        count(&self.metrics, operation, self.component, error);
    }
}

/// Count `operation` by `component`, which failed with `error` or
/// succeeded; failures a retry could not get past are not counted.
fn count(
    metrics: &Metrics,
    operation: StoreOperation,
    component: StoreComponent,
    error: Option<&FileStoreError>,
) {
    match error {
        None => metrics.file_storage(operation, component, StoreStatus::Success),
        Some(error) if transient(error) => {
            metrics.file_storage(operation, component, StoreStatus::Exhausted);
        }
        Some(_) => {}
    }
}

#[async_trait]
impl FileStore for ObservedFileStore {
    fn identity(&self) -> &StoreIdentity {
        self.inner.identity()
    }

    async fn begin_write(
        &self,
        key: &str,
        reserved_bytes: u64,
    ) -> Result<Box<dyn FileStoreWriter>, FileStoreError> {
        match self.inner.begin_write(key, reserved_bytes).await {
            Ok(inner) => Ok(Box::new(ObservedWriter {
                inner,
                metrics: self.metrics.clone(),
                component: self.component,
            })),
            Err(error) => {
                self.count(StoreOperation::Store, Some(&error));
                Err(error)
            }
        }
    }

    async fn read(&self, key: &str) -> Result<FileStream<FileStoreError>, FileStoreError> {
        let result = self.inner.read(key).await;
        self.count(StoreOperation::Retrieve, result.as_ref().err());
        result
    }

    async fn delete(&self, key: &str) -> Result<(), FileStoreError> {
        let result = self.inner.delete(key).await;
        self.count(StoreOperation::Delete, result.as_ref().err());
        result
    }
}

/// A writer that counts its commit as one store operation.
struct ObservedWriter {
    /// The writer doing the work.
    inner: Box<dyn FileStoreWriter>,
    /// Where the operation is counted.
    metrics: Metrics,
    /// The role writing.
    component: StoreComponent,
}

#[async_trait]
impl FileStoreWriter for ObservedWriter {
    async fn write_chunk(&mut self, chunk: Bytes) -> Result<(), FileStoreError> {
        let result = self.inner.write_chunk(chunk).await;
        if let Err(error) = &result {
            count(
                &self.metrics,
                StoreOperation::Store,
                self.component,
                Some(error),
            );
        }
        result
    }

    async fn finish(self: Box<Self>) -> Result<u64, FileStoreError> {
        let Self {
            inner,
            metrics,
            component,
        } = *self;
        let result = inner.finish().await;
        count(
            &metrics,
            StoreOperation::Store,
            component,
            result.as_ref().err(),
        );
        result
    }

    async fn abort(self: Box<Self>) -> Result<(), FileStoreError> {
        self.inner.abort().await
    }
}
