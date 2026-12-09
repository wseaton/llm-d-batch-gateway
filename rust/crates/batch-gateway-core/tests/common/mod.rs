//! Byte-store checks every [`FileStore`] backend must pass, and test
//! fixtures shared by the store test binaries.

#![allow(dead_code, reason = "each test binary uses a different subset")]

use std::path::{Path, PathBuf};

use batch_gateway_core::{
    files::store::{FileStore, FileStoreError, object_store_adapter::MULTIPART_PART_BYTES},
    ids::{OpensslRandom, random_token},
};
use bytes::Bytes;
use futures::TryStreamExt as _;

/// A fresh object key under `files/`.
pub fn key() -> String {
    format!("files/{}", random_token(&OpensslRandom).unwrap())
}

/// Deterministic, non-repeating-per-part content of `len` bytes.
pub fn body(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 31 + i / 7919) % 251).unwrap())
        .collect()
}

/// Read a whole object.
pub async fn read_all(store: &dyn FileStore, key: &str) -> Result<Vec<u8>, FileStoreError> {
    let chunks: Vec<Bytes> = store.read(key).await?.try_collect().await?;
    Ok(chunks.concat())
}

/// Write `content` in `chunk`-sized pieces and publish it.
pub async fn write(store: &dyn FileStore, key: &str, content: &[u8], chunk: usize) -> u64 {
    let reserved = u64::try_from(content.len()).unwrap();
    let mut writer = store.begin_write(key, reserved).await.unwrap();
    for piece in content.chunks(chunk) {
        writer
            .write_chunk(Bytes::copy_from_slice(piece))
            .await
            .unwrap();
    }
    writer.finish().await.unwrap()
}

/// Small and empty objects round-trip, including chunks of every size class.
pub async fn round_trip(store: &dyn FileStore) {
    let empty = key();
    assert_eq!(write(store, &empty, &[], 1).await, 0);
    assert_eq!(read_all(store, &empty).await.unwrap(), Vec::<u8>::new());

    let small = key();
    let content = body(10_000);
    assert_eq!(write(store, &small, &content, 333).await, 10_000);
    assert_eq!(read_all(store, &small).await.unwrap(), content);
    store.delete(&empty).await.unwrap();
    store.delete(&small).await.unwrap();
}

/// A body over two parts is written as a multipart upload and reads back
/// byte for byte, whether it arrives in small chunks or one large chunk.
pub async fn multipart(store: &dyn FileStore) -> Vec<String> {
    let content = body(2 * MULTIPART_PART_BYTES + 12_345);
    let mut keys = Vec::new();
    for chunk in [1 << 20, content.len()] {
        let key = key();
        let written = write(store, &key, &content, chunk).await;
        assert_eq!(written, u64::try_from(content.len()).unwrap());
        let read = read_all(store, &key).await.unwrap();
        assert_eq!(read.len(), content.len());
        assert!(read == content, "multipart content differs (chunk {chunk})");
        keys.push(key);
    }
    keys
}

/// Neither an aborted nor a dropped writer publishes an object.
pub async fn unfinished_writes_publish_nothing(store: &dyn FileStore) {
    let aborted = key();
    let mut writer = store.begin_write(&aborted, 1 << 30).await.unwrap();
    writer.write_chunk(Bytes::from(body(1000))).await.unwrap();
    writer.abort().await.unwrap();
    assert!(matches!(
        read_all(store, &aborted).await,
        Err(FileStoreError::NotFound)
    ));

    let aborted_multipart = key();
    let mut writer = store
        .begin_write(&aborted_multipart, 1 << 30)
        .await
        .unwrap();
    writer
        .write_chunk(Bytes::from(body(MULTIPART_PART_BYTES + 1)))
        .await
        .unwrap();
    writer.abort().await.unwrap();
    assert!(matches!(
        read_all(store, &aborted_multipart).await,
        Err(FileStoreError::NotFound)
    ));

    let dropped = key();
    let mut writer = store.begin_write(&dropped, 1 << 30).await.unwrap();
    writer.write_chunk(Bytes::from(body(1000))).await.unwrap();
    drop(writer);
    assert!(matches!(
        read_all(store, &dropped).await,
        Err(FileStoreError::NotFound)
    ));
}

/// The writer never accepts more than its reservation.
pub async fn writer_enforces_its_reservation(store: &dyn FileStore) {
    let key = key();
    let mut writer = store.begin_write(&key, 10).await.unwrap();
    writer
        .write_chunk(Bytes::from_static(b"0123456789"))
        .await
        .unwrap();
    assert!(matches!(
        writer.write_chunk(Bytes::from_static(b"x")).await,
        Err(FileStoreError::UploadTooLarge)
    ));
    assert_eq!(writer.finish().await.unwrap(), 10);
    assert_eq!(read_all(store, &key).await.unwrap(), b"0123456789");
    store.delete(&key).await.unwrap();
}

/// Delete removes an object, and repeating it or deleting a missing key
/// succeeds.
pub async fn delete_is_idempotent(store: &dyn FileStore) {
    let key = key();
    write(store, &key, b"bytes", 5).await;
    store.delete(&key).await.unwrap();
    assert!(matches!(
        read_all(store, &key).await,
        Err(FileStoreError::NotFound)
    ));
    store.delete(&key).await.unwrap();
    store.delete(&self::key()).await.unwrap();
}

/// Keys that are not canonical non-root paths are rejected before any I/O.
pub async fn invalid_keys_are_rejected(store: &dyn FileStore) {
    for bad in [
        "",
        "/",
        "/files/a",
        "files//a",
        "files/a/",
        "files/../a",
        "files/.",
    ] {
        assert!(
            matches!(
                store.begin_write(bad, 1).await,
                Err(FileStoreError::InvalidKey)
            ),
            "begin_write {bad:?}"
        );
        assert!(
            matches!(store.read(bad).await, Err(FileStoreError::InvalidKey)),
            "read {bad:?}"
        );
        assert!(
            matches!(store.delete(bad).await, Err(FileStoreError::InvalidKey)),
            "delete {bad:?}"
        );
    }
}

/// Every check above, in order.
pub async fn conformance(store: &dyn FileStore) -> Vec<String> {
    round_trip(store).await;
    let keys = multipart(store).await;
    unfinished_writes_publish_nothing(store).await;
    writer_enforces_its_reservation(store).await;
    delete_is_idempotent(store).await;
    invalid_keys_are_rejected(store).await;
    keys
}

/// A directory under the system temp dir, removed on drop.
pub struct TempDir(PathBuf);

impl TempDir {
    /// Create a uniquely named directory.
    pub fn new() -> Self {
        let path = std::env::temp_dir().join(format!(
            "batch-gateway-test-{}",
            random_token(&OpensslRandom).unwrap()
        ));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    /// The directory.
    pub fn path(&self) -> &Path {
        &self.0
    }

    /// Paths of every regular file below the directory, relative to it.
    pub fn files(&self) -> Vec<String> {
        fn walk(root: &Path, dir: &Path, out: &mut Vec<String>) {
            for entry in std::fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    walk(root, &path, out);
                } else {
                    out.push(
                        path.strip_prefix(root)
                            .unwrap()
                            .to_string_lossy()
                            .into_owned(),
                    );
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.0, &self.0, &mut out);
        out.sort();
        out
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}
