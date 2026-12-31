//! Adapter that exposes any [`object_store::ObjectStore`] as an [`ObjectBackend`].

use std::ops::Range;
use std::path::Path;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::path::{Path as StoreObjectPath, PathPart};
use object_store::{
    Error as ObjectStoreError, MultipartUpload, ObjectStore, ObjectStoreExt, PutMode,
    PutOptions,
};
use tokio::io::AsyncReadExt;
use tracing::warn;

use super::ObjectBackend;
use crate::error::{StorageError, StorageResult};
use crate::object::{ListEntry, ObjectInfo, ObjectPath};

/// Path validation contract shared between [`ObjectStoreBackend`] and
/// callers that parse materialized physical object keys and prefixes.
///
/// Validation runs directly against [`PathPart::parse`] without allocating
/// intermediate `String` buffers, ensuring exact agreement with
/// [`ObjectStoreBackend`]'s lossless key handling.
pub struct ObjectStorePathContract;

impl ObjectStorePathContract {
    /// Validate a complete physical object key (non-empty, no leading/trailing
    /// `'/'`, no empty segments, no `.` or `..` segments, no ASCII control
    /// bytes).
    pub fn validate_key(key: &str) -> StorageResult<()> {
        if key.is_empty() {
            return Err(StorageError::invalid_path("missing object key"));
        }
        if key.starts_with('/') || key.ends_with('/') {
            return Err(StorageError::invalid_path(format!(
                "object key {key:?} cannot be represented losslessly by object_store"
            )));
        }
        for segment in key.split('/') {
            if segment.is_empty() {
                return Err(StorageError::invalid_path(format!(
                    "object key {key:?} must not contain empty path segments"
                )));
            }
            PathPart::parse(segment).map_err(|error| {
                StorageError::invalid_path(format!(
                    "object key {key:?} cannot be represented losslessly by object_store: {error}"
                ))
            })?;
        }
        Ok(())
    }

    /// Validate a physical directory prefix (such as a table root, server
    /// `scope`, or `list` prefix), allowing at most one trailing `'/'`.
    pub fn validate_directory_prefix(prefix: &str) -> StorageResult<()> {
        let trimmed = prefix.strip_suffix('/').unwrap_or(prefix);
        if trimmed.is_empty() {
            return Err(StorageError::invalid_path(format!(
                "prefix {prefix:?} cannot be represented losslessly by object_store"
            )));
        }
        Self::validate_key(trimmed)
    }

    /// Validate a literal key prefix (such as an Iceberg REST vended
    /// credential prefix) that does not need to end at a path-segment boundary.
    ///
    /// Completed segments before any `'/'` must satisfy [`PathPart::parse`];
    /// an incomplete trailing segment may be `"."` or `".."` (matching keys
    /// such as `data/.hidden.parquet`), while empty segments and ASCII control
    /// characters remain rejected.
    pub fn validate_key_prefix(prefix: &str) -> StorageResult<()> {
        if prefix.is_empty() {
            return Ok(());
        }
        if prefix.starts_with('/') {
            return Err(StorageError::invalid_path(format!(
                "prefix {prefix:?} must not contain empty path segments"
            )));
        }
        if let Some(directory) = prefix.strip_suffix('/') {
            if directory.is_empty() {
                return Err(StorageError::invalid_path(format!(
                    "prefix {prefix:?} cannot be represented losslessly by object_store"
                )));
            }
            return Self::validate_key(directory);
        }
        let (completed, tail) = match prefix.rsplit_once('/') {
            Some((completed, tail)) => (Some(completed), tail),
            None => (None, prefix),
        };
        if let Some(completed) = completed {
            Self::validate_key(completed)?;
        }
        if tail.chars().any(|ch| ch.is_ascii_control()) {
            return Err(StorageError::invalid_path(format!(
                "prefix {prefix:?} cannot be represented losslessly by object_store"
            )));
        }
        Ok(())
    }
}

/// Adapter that exposes any [`ObjectStore`] client as an [`ObjectBackend`].
///
/// When constructed with [`ObjectStoreBackend::for_bucket`], the adapter is pinned to a single
/// bucket and reads targeting any other bucket surface as `NotFound`.
pub struct ObjectStoreBackend {
    store: Arc<dyn ObjectStore>,
    bucket: String,
}

impl ObjectStoreBackend {
    /// Wrap an [`ObjectStore`] that is scoped to a single `bucket`.
    pub fn for_bucket(
        store: Arc<dyn ObjectStore>,
        bucket: impl Into<String>,
    ) -> Self {
        Self {
            store,
            bucket: bucket.into(),
        }
    }

    fn parse_object_path(key: &str) -> StorageResult<StoreObjectPath> {
        if key.is_empty() {
            return Err(StorageError::invalid_path("missing object key"));
        }
        let parsed = StoreObjectPath::parse(key).map_err(|error| {
            StorageError::invalid_path(format!(
                "object key {key:?} cannot be represented losslessly by object_store: {error}"
            ))
        })?;
        if parsed.as_ref() != key {
            return Err(StorageError::invalid_path(format!(
                "object key {key:?} cannot be represented losslessly by object_store"
            )));
        }
        Ok(parsed)
    }

    fn location(&self, key: &ObjectPath) -> StorageResult<StoreObjectPath> {
        if self.bucket != key.bucket() {
            return Err(StorageError::not_found(key.to_string()));
        }
        Self::parse_object_path(key.key())
    }

    /// Returns `true` when this backend is responsible for `bucket`.
    ///
    /// Mirrors the bucket check inside [`Self::location`].
    fn services_bucket(&self, bucket: &str) -> bool {
        self.bucket == bucket
    }

    fn parse_prefix_path(
        prefix: Option<&str>,
    ) -> StorageResult<Option<StoreObjectPath>> {
        // `object_store::Path::parse` collapses `""` and `"/"` into `Path::ROOT`,
        // and `ListClientExt::list_paginated` appends `'/'` to any non-empty
        // `Path`. Collapse `None`/`Some("")` to whole-bucket listing, accept at
        // most one optional trailing `'/'` for directory prefixes, and reject
        // any prefix that `object_store::Path` cannot represent losslessly
        // (leading `'/'`, empty segments `//`, `.`/`..`, or control bytes).
        let Some(prefix) = prefix.filter(|prefix| !prefix.is_empty()) else {
            return Ok(None);
        };
        let trimmed = prefix.strip_suffix('/').unwrap_or(prefix);
        if trimmed.is_empty() {
            return Err(StorageError::invalid_path(format!(
                "list prefix {prefix:?} cannot be represented losslessly by object_store"
            )));
        }
        Self::parse_object_path(trimmed).map(Some)
    }
}

#[async_trait]
impl ObjectBackend for ObjectStoreBackend {
    async fn head(&self, key: &ObjectPath) -> StorageResult<ObjectInfo> {
        let location = self.location(key)?;
        let meta = self
            .store
            .head(&location)
            .await
            .map_err(|error| match error {
                ObjectStoreError::NotFound { .. } => {
                    StorageError::not_found(key.to_string())
                }
                error => {
                    StorageError::backend_source(format!("head object {key}"), error)
                }
            })?;
        Ok(ObjectInfo {
            size: meta.size,
            etag: meta.e_tag,
        })
    }

    async fn get_range(
        &self,
        key: &ObjectPath,
        range: Range<u64>,
    ) -> StorageResult<bytes::Bytes> {
        let location = self.location(key)?;
        let data = self
            .store
            .get_range(&location, range.clone())
            .await
            .map_err(|error| match error {
                ObjectStoreError::NotFound { .. } => {
                    StorageError::not_found(key.to_string())
                }
                error => StorageError::backend_source(
                    format!("read object range {range:?} for {key}"),
                    error,
                ),
            })?;
        Ok(data)
    }

    async fn put_from_file(
        &self,
        key: &ObjectPath,
        path: &Path,
        len: u64,
    ) -> StorageResult<ObjectInfo> {
        let location = self.location(key)?;
        let mut upload =
            self.store.put_multipart(&location).await.map_err(|error| {
                StorageError::backend_source(
                    format!("start multipart upload for {key}"),
                    error,
                )
            })?;

        if let Err(io_error) =
            stream_file_to_multipart(upload.as_mut(), path, len).await
        {
            // Best-effort abort so the backend does not accumulate an orphan multipart upload.
            let _ = upload.abort().await;
            return Err(StorageError::io(
                format!("upload staging file for {key}"),
                io_error,
            ));
        }

        let result = match upload.complete().await {
            Ok(result) => result,
            Err(error) => {
                // Dropping a multipart handle cannot release parts on stores such as S3 and GCS.
                // Without a successful completion result, make a best-effort attempt to abort any
                // multipart session that remains. Preserve the completion error as the operation
                // result; lifecycle rules remain the fallback when cleanup also fails.
                if let Err(abort_error) = upload.abort().await {
                    warn!(
                        key = %key,
                        error = %abort_error,
                        "failed to abort multipart upload after completion error",
                    );
                }
                return Err(StorageError::backend_source(
                    format!("complete multipart upload for {key}"),
                    error,
                ));
            }
        };

        Ok(ObjectInfo {
            size: len,
            etag: result.e_tag,
        })
    }

    async fn put_if_absent(
        &self,
        key: &ObjectPath,
        data: bytes::Bytes,
    ) -> StorageResult<ObjectInfo> {
        let location = self.location(key)?;
        let size = data.len() as u64;
        let result = self
            .store
            .put_opts(
                &location,
                data.into(),
                PutOptions {
                    mode: PutMode::Create,
                    ..PutOptions::default()
                },
            )
            .await
            .map_err(|error| match error {
                ObjectStoreError::AlreadyExists { .. } => {
                    StorageError::busy(format!("object {key} already exists"))
                }
                error => StorageError::backend_source(
                    format!("create object {key} without overwrite"),
                    error,
                ),
            })?;
        Ok(ObjectInfo {
            size,
            etag: result.e_tag,
        })
    }

    fn list(
        &self,
        bucket: &str,
        prefix: Option<&str>,
    ) -> BoxStream<'static, StorageResult<ListEntry>> {
        if !self.services_bucket(bucket) {
            // The bucket is not served by this backend (bucket-pinned to a different bucket).
            // Mirroring `head`/`get_range` would yield NotFound, but list is a stream over a
            // possibly-empty namespace — an empty stream is the more accurate signal.
            return stream::empty().boxed();
        }
        let prefix = match Self::parse_prefix_path(prefix) {
            Ok(prefix) => prefix,
            Err(error) => return stream::once(async move { Err(error) }).boxed(),
        };
        // `object_store`'s S3/Azure LIST parsers invoke `Path::parse()`, which
        // strips a trailing `'/'` from directory-marker objects (e.g.
        // `"warehouse/orders/"` becomes `"warehouse/orders"`). Enforce that
        // every returned entry stays strictly underneath the requested
        // directory prefix so `DeleteTree` and prefix consumers can never
        // escape to a sibling object outside the prefix.
        //
        // Upstream limitation: nested zero-byte directory markers inside the
        // prefix (`"warehouse/orders/sub/"`) are normalized to
        // `"warehouse/orders/sub"` before reaching `ObjectStoreBackend`, so
        // full directory-marker preservation requires an upstream
        // `object_store` LIST parser change. This layer intentionally enforces
        // the requested directory-prefix boundary rather than forking
        // `object_store` or maintaining custom provider LIST parsers; callers
        // (`DeleteTree`, connectors, orphan cleanup) should not add ad-hoc
        // deduplication because physical identity is already lost upstream.
        let required_dir_prefix =
            prefix.as_ref().map(|path| format!("{}/", path.as_ref()));
        let bucket_label = bucket.to_string();
        self.store
            .list(prefix.as_ref())
            .map(move |result| match result {
                Ok(meta) => {
                    let key = meta.location.to_string();
                    if let Some(dir_prefix) = required_dir_prefix.as_deref()
                        && !key.starts_with(dir_prefix)
                    {
                        return Err(StorageError::invalid_path(format!(
                            "listed object key {key:?} fell outside requested prefix {dir_prefix:?}"
                        )));
                    }
                    Ok(ListEntry {
                        key,
                        size: meta.size,
                        etag: meta.e_tag,
                        last_modified_ms: Some(
                            meta.last_modified.timestamp_millis(),
                        ),
                    })
                }
                Err(error) => Err(StorageError::backend_source(
                    format!("list objects in bucket {bucket_label}"),
                    error,
                )),
            })
            .boxed()
    }

    async fn delete(&self, key: &ObjectPath) -> StorageResult<()> {
        let location = self.location(key)?;
        match self.store.delete(&location).await {
            Ok(()) => Ok(()),
            Err(ObjectStoreError::NotFound { .. }) => Ok(()),
            Err(error) => Err(StorageError::backend_source(
                format!("delete object {key}"),
                error,
            )),
        }
    }

    fn delete_stream(
        &self,
        bucket: &str,
        keys: BoxStream<'static, StorageResult<String>>,
    ) -> BoxStream<'static, StorageResult<String>> {
        if !self.services_bucket(bucket) {
            // Drain the input as failures: a delete pipeline targeting a bucket this backend
            // does not serve is a configuration error worth surfacing.
            let bucket_label = bucket.to_string();
            return keys
                .map(move |item| match item {
                    Err(error) => Err(error),
                    Ok(_) => {
                        Err(StorageError::not_found(format!("bucket {bucket_label}")))
                    }
                })
                .boxed();
        }

        // `ObjectStore::delete_stream` takes a `BoxStream<'static, Result<Path, ObjectStoreError>>`;
        // validate each key losslessly and carry any `StorageError` transparently
        // through the stream without silently re-encoding `%` or collapsing `//`.
        let key_paths: BoxStream<'static, object_store::Result<StoreObjectPath>> =
            keys.map(|item| {
                item.and_then(|key| Self::parse_object_path(&key))
                    .map_err(|error| ObjectStoreError::Generic {
                        store: "lagodb-storage",
                        source: Box::new(error),
                    })
            })
            .boxed();

        let bucket_label = bucket.to_string();
        self.store
            .delete_stream(key_paths)
            .map(move |result| match result {
                Ok(path) => Ok(path.to_string()),
                Err(ObjectStoreError::NotFound { path, .. }) => Ok(path),
                Err(ObjectStoreError::Generic {
                    store: "lagodb-storage",
                    source,
                }) => match source.downcast::<StorageError>() {
                    Ok(error) => Err(*error),
                    Err(source) => Err(StorageError::backend_source(
                        format!("delete object in bucket {bucket_label}"),
                        ObjectStoreError::Generic {
                            store: "lagodb-storage",
                            source,
                        },
                    )),
                },
                Err(error) => Err(StorageError::backend_source(
                    format!("delete object in bucket {bucket_label}"),
                    error,
                )),
            })
            .boxed()
    }
}

// ---- private helper: multipart streaming --------------------------------------------------------

/// Streams `path` into a backend multipart uploader in fixed-size parts.
///
/// Private to the `object_store` backend: staging uploads to an `ObjectStore`-backed target
/// go through [`ObjectStoreBackend::put_from_file`], which is the sole caller. Other backends
/// (e.g. [`crate::backend::MemoryObjectBackend`]) implement `put_from_file` directly without
/// a multipart abstraction.
///
/// Parts are uploaded **sequentially**. `object_store` allows the returned `UploadPart` futures
/// to be awaited in parallel for higher throughput, but doing so cleanly requires bounded
/// concurrency plus cancel-safe error handling against the multipart upload state. The
/// sequential path is enough for the current workload; the parallel variant is a later
/// performance task.
///
/// Each part is read straight into a `Vec<u8>` that is moved into `PutPayload`. That move is
/// zero-copy (`PutPayload::from(Vec<u8>)` reuses the underlying allocation as `Bytes`), so the
/// upload makes exactly one allocation per part and never copies the staged bytes again after
/// reading them off disk.
async fn stream_file_to_multipart<U: MultipartUpload + ?Sized>(
    upload: &mut U,
    path: &Path,
    expected_len: u64,
) -> std::io::Result<()> {
    /// 8 MiB: comfortably above the S3/R2 5 MiB minimum part size so multipart uploads are
    /// valid, and small enough that memory pressure per concurrent upload stays bounded.
    const MULTIPART_UPLOAD_CHUNK_BYTES: usize = 8 * 1024 * 1024;

    let mut file = tokio::fs::File::open(path).await?;
    let mut remaining = expected_len;
    while remaining > 0 {
        let part_len =
            std::cmp::min(remaining, MULTIPART_UPLOAD_CHUNK_BYTES as u64) as usize;
        let mut chunk = vec![0_u8; part_len];
        if let Err(error) = file.read_exact(&mut chunk).await {
            return Err(if error.kind() == std::io::ErrorKind::UnexpectedEof {
                std::io::Error::new(
                    std::io::ErrorKind::UnexpectedEof,
                    "staging file ended before reported length during upload",
                )
            } else {
                error
            });
        }
        upload
            .put_part(object_store::PutPayload::from(chunk))
            .await
            .map_err(|error| std::io::Error::other(error.to_string()))?;
        remaining -= part_len as u64;
    }
    Ok(())
}

#[cfg(test)]
mod tests;
