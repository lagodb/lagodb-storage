use std::fmt;
use std::path::PathBuf;
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use futures::TryStreamExt;
use object_store::memory::InMemory;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, ObjectMeta, PutMultipartOptions,
    PutPayload, PutResult, Result as StoreResult,
};
use tokio::fs;
use tokio::io::AsyncWriteExt;

use super::*;
use crate::error::StorageErrorKind;

#[tokio::test]
async fn adapts_object_store_bucket_reads() {
    let store = Arc::new(InMemory::new());
    let location = StoreObjectPath::from("path/file.txt");
    store
        .put(&location, b"hello object store".as_ref().into())
        .await
        .unwrap();

    let backend = ObjectStoreBackend::for_bucket(store, "bucket");
    let key = ObjectPath::new("bucket", "path/file.txt").unwrap();

    let info = backend.head(&key).await.unwrap();
    assert_eq!(info.size, 18);
    let data = backend.get_range(&key, 6..12).await.unwrap();
    assert_eq!(&data[..], b"object");

    let missing = ObjectPath::new("bucket", "path/missing.txt").unwrap();
    assert_eq!(
        backend.head(&missing).await.unwrap_err().kind(),
        StorageErrorKind::NotFound,
    );
    assert_eq!(
        backend.get_range(&missing, 0..4).await.unwrap_err().kind(),
        StorageErrorKind::NotFound,
    );
}

#[tokio::test]
async fn list_returns_objects_under_prefix_and_strips_bucket_label() {
    let store = Arc::new(InMemory::new());
    for path in ["a/1", "a/2", "b/3"] {
        store
            .put(&StoreObjectPath::from(path), b"x".as_ref().into())
            .await
            .unwrap();
    }
    let backend = ObjectStoreBackend::for_bucket(store, "bucket");

    let entries = backend.list("bucket", Some("a/"));
    let mut keys: Vec<String> = entries
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    assert_eq!(keys, vec!["a/1".to_string(), "a/2".to_string()]);

    let entries = backend.list("bucket", None);
    let mut keys: Vec<String> = entries
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();
    keys.sort();
    assert_eq!(
        keys,
        vec!["a/1".to_string(), "a/2".to_string(), "b/3".to_string()]
    );
}

#[tokio::test]
async fn list_on_unrelated_pinned_bucket_yields_empty_stream() {
    let store = Arc::new(InMemory::new());
    store
        .put(&StoreObjectPath::from("only-here"), b"x".as_ref().into())
        .await
        .unwrap();
    let backend = ObjectStoreBackend::for_bucket(store, "bucket-a");

    let keys: Vec<String> = backend
        .list("bucket-b", None)
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();

    assert!(
        keys.is_empty(),
        "list against an unrelated bucket must be empty"
    );
}

#[tokio::test]
async fn delete_existing_or_missing_succeeds_idempotently() {
    let store = Arc::new(InMemory::new());
    store
        .put(&StoreObjectPath::from("doomed"), b"bye".as_ref().into())
        .await
        .unwrap();

    let backend = ObjectStoreBackend::for_bucket(store, "bucket");
    let key = ObjectPath::new("bucket", "doomed").unwrap();

    backend.delete(&key).await.unwrap();
    // Second delete is idempotent: backend disagreement on existed-vs-missing is hidden by
    // the trait contract.
    backend.delete(&key).await.unwrap();
}

#[tokio::test]
async fn delete_stream_removes_listed_keys_and_passes_through_already_missing() {
    let store = Arc::new(InMemory::new());
    for path in ["a/1", "a/2", "a/3"] {
        store
            .put(&StoreObjectPath::from(path), b"x".as_ref().into())
            .await
            .unwrap();
    }
    let backend = ObjectStoreBackend::for_bucket(store.clone(), "bucket");

    let keys = stream::iter(
        [
            "a/1".to_string(),
            "a/2".to_string(),
            "a/never-existed".to_string(),
        ]
        .into_iter()
        .map(Ok),
    )
    .boxed();

    let mut deleted: Vec<String> = backend
        .delete_stream("bucket", keys)
        .try_collect()
        .await
        .unwrap();
    deleted.sort();
    assert_eq!(
        deleted,
        vec![
            "a/1".to_string(),
            "a/2".to_string(),
            "a/never-existed".to_string()
        ]
    );

    // Surviving object stays.
    let remaining: Vec<String> = backend
        .list("bucket", None)
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(remaining, vec!["a/3".to_string()]);
}

#[tokio::test]
async fn put_from_file_streams_bytes_through_multipart_upload() {
    static NONCE: AtomicU64 = AtomicU64::new(0);

    let tmp = {
        let stamp = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos();
        let nonce = NONCE.fetch_add(1, Ordering::Relaxed);
        PathBuf::from("/tmp").join(format!(
            "lagodb-storage-object-store-put-{}-{stamp}-{nonce}",
            process::id(),
        ))
    };
    fs::create_dir_all(&tmp).await.unwrap();
    let staging_path = tmp.join("staging");
    let mut file = fs::File::create(&staging_path).await.unwrap();
    let data = b"put_from_file-bytes".to_vec();
    file.write_all(&data).await.unwrap();
    file.flush().await.unwrap();

    let store = Arc::new(InMemory::new());
    let backend = ObjectStoreBackend::for_bucket(store.clone(), "bucket");
    let key = ObjectPath::new("bucket", "uploaded.txt").unwrap();

    let info = backend
        .put_from_file(&key, &staging_path, data.len() as u64)
        .await
        .unwrap();

    assert_eq!(info.size, data.len() as u64);
    let readback = backend.get_range(&key, 0..info.size).await.unwrap();
    assert_eq!(readback, data);
}

#[tokio::test]
async fn percent_encoded_keys_roundtrip_and_delete_without_double_encoding() {
    let store = Arc::new(InMemory::new());
    let backend = ObjectStoreBackend::for_bucket(store.clone(), "bucket");
    let keys = [
        "Order%20Details/metadata/v1.metadata.json",
        "Order%20Details/data/category=a%2Fb/part-0.parquet",
        "Order%20Details/data/category=a%23b/part-1.parquet",
        "decoded/my file #1.parquet",
    ];

    for raw_key in keys {
        let path = ObjectPath::new("bucket", raw_key).unwrap();
        backend
            .put_if_absent(&path, Bytes::from_static(b"payload"))
            .await
            .unwrap();

        // Verify an external client sees the exact physical object key,
        // never a double-encoded `%2520` / `%252F` / `%2523` key.
        let physical = StoreObjectPath::parse(raw_key).unwrap();
        assert_eq!(physical.as_ref(), raw_key);
        let meta = store.head(&physical).await.unwrap();
        assert_eq!(meta.size, 7);

        let info = backend.head(&path).await.unwrap();
        assert_eq!(info.size, 7);
        let bytes = backend.get_range(&path, 0..7).await.unwrap();
        assert_eq!(&bytes[..], b"payload");
    }

    let mut listed: Vec<String> = backend
        .list("bucket", Some("Order%20Details/data/"))
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();
    listed.sort();
    assert_eq!(
        listed,
        vec![
            "Order%20Details/data/category=a%23b/part-1.parquet".to_string(),
            "Order%20Details/data/category=a%2Fb/part-0.parquet".to_string(),
        ]
    );

    let deleted_key = ObjectPath::new("bucket", keys[0]).unwrap();
    backend.delete(&deleted_key).await.unwrap();
    assert!(
        store
            .head(&StoreObjectPath::parse(keys[0]).unwrap())
            .await
            .is_err()
    );

    // Pipe remaining listed percent-encoded keys into bulk delete_stream and
    // confirm only the unrelated prefix survives in the underlying store.
    let remaining_under_prefix: Vec<String> = backend
        .list("bucket", Some("Order%20Details/"))
        .map_ok(|entry| entry.key)
        .try_collect()
        .await
        .unwrap();
    assert_eq!(remaining_under_prefix.len(), 2);

    let deleted: Vec<String> = backend
        .delete_stream(
            "bucket",
            stream::iter(remaining_under_prefix.into_iter().map(Ok)).boxed(),
        )
        .try_collect()
        .await
        .unwrap();
    assert_eq!(deleted.len(), 2);

    let surviving: Vec<String> = store
        .list(None)
        .map_ok(|meta| meta.location.to_string())
        .try_collect()
        .await
        .unwrap();
    assert_eq!(surviving, vec![keys[3].to_string()]);
}

#[tokio::test]
async fn rejects_lossy_keys_and_prefixes() {
    let store = Arc::new(InMemory::new());
    let backend = ObjectStoreBackend::for_bucket(store, "bucket");

    let invalid_key = "relative/../escape";
    let path = ObjectPath::new("bucket", invalid_key).unwrap();
    assert!(matches!(
        backend.head(&path).await,
        Err(StorageError::InvalidPath { .. })
    ));

    // Verify `delete_stream` preserves `InvalidPath` across the upstream
    // `ObjectStoreError::Generic` bridge instead of collapsing to `Backend`.
    let delete_err = backend
        .delete_stream(
            "bucket",
            stream::iter([Ok(invalid_key.to_string())]).boxed(),
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(matches!(delete_err, StorageError::InvalidPath { .. }));

    let list_err = backend
        .list("bucket", Some("/"))
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(matches!(list_err, StorageError::InvalidPath { .. }));
}

#[derive(Debug)]
struct DirectoryMarkerListStore(InMemory);

impl fmt::Display for DirectoryMarkerListStore {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("DirectoryMarkerListStore")
    }
}

#[async_trait]
impl ObjectStore for DirectoryMarkerListStore {
    async fn put_opts(
        &self,
        location: &StoreObjectPath,
        payload: PutPayload,
        opts: PutOptions,
    ) -> StoreResult<PutResult> {
        self.0.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &StoreObjectPath,
        opts: PutMultipartOptions,
    ) -> StoreResult<Box<dyn MultipartUpload>> {
        self.0.put_multipart_opts(location, opts).await
    }

    async fn get_opts(
        &self,
        location: &StoreObjectPath,
        options: GetOptions,
    ) -> StoreResult<GetResult> {
        self.0.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, StoreResult<StoreObjectPath>>,
    ) -> BoxStream<'static, StoreResult<StoreObjectPath>> {
        self.0.delete_stream(locations)
    }

    fn list(
        &self,
        _prefix: Option<&StoreObjectPath>,
    ) -> BoxStream<'static, StoreResult<ObjectMeta>> {
        // Simulate an S3/Azure LIST returning `"warehouse/orders/"` after
        // `object_store::Path::parse` stripped the trailing `'/'` into
        // `"warehouse/orders"`.
        self.0.list(None)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&StoreObjectPath>,
    ) -> StoreResult<ListResult> {
        self.0.list_with_delimiter(prefix).await
    }

    async fn copy_opts(
        &self,
        from: &StoreObjectPath,
        to: &StoreObjectPath,
        options: CopyOptions,
    ) -> StoreResult<()> {
        self.0.copy_opts(from, to, options).await
    }
}

#[tokio::test]
async fn list_rejects_normalized_directory_marker_outside_prefix() {
    let inner = InMemory::new();
    inner
        .put(
            &StoreObjectPath::parse("warehouse/orders").unwrap(),
            b"sibling".as_ref().into(),
        )
        .await
        .unwrap();
    inner
        .put(
            &StoreObjectPath::parse("warehouse/orders/child.parquet").unwrap(),
            b"child".as_ref().into(),
        )
        .await
        .unwrap();

    let backend = ObjectStoreBackend::for_bucket(
        Arc::new(DirectoryMarkerListStore(inner)),
        "bucket",
    );
    let error = backend
        .list("bucket", Some("warehouse/orders/"))
        .try_collect::<Vec<_>>()
        .await
        .unwrap_err();
    assert!(
        matches!(error, StorageError::InvalidPath { .. }),
        "expected InvalidPath for escaped directory marker, got {error:?}"
    );
}

#[test]
fn path_contract_matches_object_store_parser_and_distinguishes_prefix_kinds() {
    for valid_key in [
        "Order%20Details/data/cat=a%2Fb/part.parquet",
        "data/.hidden.parquet",
        "data/..double-dot.parquet",
        "plain/file with space.parquet",
    ] {
        assert!(
            ObjectStorePathContract::validate_key(valid_key).is_ok(),
            "expected valid key {valid_key:?}"
        );
        assert!(
            ObjectStoreBackend::parse_object_path(valid_key).is_ok(),
            "expected backend parser to accept {valid_key:?}"
        );
    }

    for invalid_key in [
        "",
        "/leading",
        "trailing/",
        "orders//v1.json",
        "orders/./v1.json",
        "orders/../v1.json",
        "orders/bad\x00char",
    ] {
        assert!(
            ObjectStorePathContract::validate_key(invalid_key).is_err(),
            "expected key rejection for {invalid_key:?}"
        );
        assert!(
            ObjectStoreBackend::parse_object_path(invalid_key).is_err(),
            "expected backend parser rejection for {invalid_key:?}"
        );
    }

    for valid_dir in [
        "warehouse/orders%2Farchive/",
        "warehouse/orders%2Farchive",
        "data/.hidden/",
    ] {
        assert!(
            ObjectStorePathContract::validate_directory_prefix(valid_dir).is_ok(),
            "expected valid directory prefix {valid_dir:?}"
        );
        assert!(
            ObjectStoreBackend::parse_prefix_path(Some(valid_dir)).is_ok(),
            "expected backend prefix parser to accept {valid_dir:?}"
        );
    }

    for invalid_dir in [
        "/",
        "/leading/",
        "orders//",
        "orders/.",
        "orders/../",
        "orders/bad\x00/",
    ] {
        assert!(
            ObjectStorePathContract::validate_directory_prefix(invalid_dir).is_err(),
            "expected directory prefix rejection for {invalid_dir:?}"
        );
        assert!(
            ObjectStoreBackend::parse_prefix_path(Some(invalid_dir)).is_err(),
            "expected backend prefix parser rejection for {invalid_dir:?}"
        );
    }

    // Literal credential prefixes may end mid-segment (for example `data/.`
    // covering `data/.hidden.parquet`), while completed `.`/`..`, empty
    // segments, and control bytes stay rejected.
    for valid_cred in [
        "",
        ".",
        "data/..",
        "data/part",
        "warehouse/orders%2Farchive/",
    ] {
        assert!(
            ObjectStorePathContract::validate_key_prefix(valid_cred).is_ok(),
            "expected valid key prefix {valid_cred:?}"
        );
    }

    for invalid_cred in [
        "/",
        "/leading",
        "data/../",
        "data/../foo",
        "data//foo",
        "data/bad\x00",
    ] {
        assert!(
            ObjectStorePathContract::validate_key_prefix(invalid_cred).is_err(),
            "expected key prefix rejection for {invalid_cred:?}"
        );
    }
}
