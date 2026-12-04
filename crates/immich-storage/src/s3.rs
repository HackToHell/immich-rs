use crate::hashing::sha256_bytes;
use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt;
use immich_config::S3Config;
use immich_core::{with_timeout, ApiError, ApiResult, StorageBackend, StorageKey, StoredObjectMeta, TimeoutPolicy};
use object_store::aws::AmazonS3Builder;
use object_store::path::Path as ObjPath;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt, PutPayload};
use std::ops::Range;
use std::sync::Arc;

/// S3/R2/MinIO `StorageBackend` backed by `object_store::aws::AmazonS3Builder`
/// with prefix normalization and strict `TimeoutPolicy::storage_op()` enforcement.
#[derive(Debug, Clone)]
pub struct S3StorageBackend {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    timeouts: TimeoutPolicy,
}

impl S3StorageBackend {
    /// Construct an `S3StorageBackend` from `immich_config::S3Config`.
    pub fn from_config(cfg: &S3Config, timeouts: TimeoutPolicy) -> ApiResult<Self> {
        let prefix = normalize_prefix(&cfg.prefix)?;

        let client_opts = ClientOptions::new()
            .with_timeout(timeouts.storage_op())
            .with_connect_timeout(timeouts.ml_connect());

        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&cfg.bucket)
            .with_region(&cfg.region)
            .with_client_options(client_opts);

        if let Some(ref endpoint) = cfg.endpoint
            && !endpoint.trim().is_empty()
        {
            if endpoint.starts_with("http://") {
                builder = builder.with_allow_http(true);
            }
            builder = builder.with_endpoint(endpoint);
        }
        if let Some(ref key_id) = cfg.access_key_id {
            builder = builder.with_access_key_id(key_id);
        }
        if let Some(ref secret) = cfg.secret_access_key {
            builder = builder.with_secret_access_key(secret);
        }

        let store = builder
            .build()
            .map_err(|e| ApiError::Internal(format!("failed to initialize S3 store: {e}")))?;

        Ok(Self {
            store: Arc::new(store),
            prefix,
            timeouts,
        })
    }

    /// Wrap any `object_store::ObjectStore` (useful for testing with `InMemory` or custom stores).
    pub fn from_store(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        timeouts: TimeoutPolicy,
    ) -> ApiResult<Self> {
        Ok(Self {
            store,
            prefix: normalize_prefix(prefix)?,
            timeouts,
        })
    }

    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    pub fn object_path(&self, key: &StorageKey) -> ApiResult<ObjPath> {
        let joined = if self.prefix.is_empty() {
            key.as_str().to_string()
        } else {
            format!("{}/{}", self.prefix, key.as_str())
        };
        ObjPath::parse(&joined)
            .map_err(|e| ApiError::BadRequest(format!("invalid object path {joined}: {e}")))
    }

    fn strip_object_path(&self, path: &ObjPath) -> Option<StorageKey> {
        let raw = path.as_ref();
        let rel = if self.prefix.is_empty() {
            raw
        } else {
            let rest = raw.strip_prefix(&self.prefix)?;
            rest.strip_prefix('/')?
        };
        StorageKey::parse(rel).ok()
    }
}

pub fn normalize_prefix(raw: &str) -> ApiResult<String> {
    if raw.contains('\0') || raw.contains('\\') {
        return Err(ApiError::BadRequest(format!("invalid S3 prefix: {raw}")));
    }
    let mut parts = Vec::new();
    for seg in raw.split('/') {
        let seg = seg.trim();
        if seg.is_empty() {
            continue;
        }
        if seg == "." || seg == ".." {
            return Err(ApiError::BadRequest(format!(
                "path traversal in S3 prefix: {raw}"
            )));
        }
        parts.push(seg);
    }
    Ok(parts.join("/"))
}

#[async_trait]
impl StorageBackend for S3StorageBackend {
    fn backend_name(&self) -> &'static str {
        "s3"
    }

    async fn put_bytes(&self, key: &StorageKey, data: Bytes) -> ApiResult<StoredObjectMeta> {
        let path = self.object_path(key)?;
        let size = data.len() as u64;
        let sha256 = sha256_bytes(&data);
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_put_bytes", async move {
            store
                .put(&path, PutPayload::from_bytes(data))
                .await
                .map_err(map_obj_err)?;
            Ok(())
        })
        .await?;

        Ok(StoredObjectMeta {
            key: key.clone(),
            size,
            sha256: Some(sha256),
            last_modified: Some(chrono::Utc::now()),
        })
    }

    async fn get_bytes(&self, key: &StorageKey) -> ApiResult<Bytes> {
        let path = self.object_path(key)?;
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_get_bytes", async move {
            let res = store.get(&path).await.map_err(map_obj_err)?;
            res.bytes().await.map_err(map_obj_err)
        })
        .await
    }

    async fn get_range(&self, key: &StorageKey, range: Range<u64>) -> ApiResult<Bytes> {
        if range.start > range.end {
            return Err(ApiError::BadRequest(format!(
                "invalid byte range {}..{}",
                range.start, range.end
            )));
        }
        if range.start == range.end {
            // Ensure object exists even for empty range
            if self.head(key).await?.is_none() {
                return Err(ApiError::NotFound(format!(
                    "object not found: {}",
                    key.as_str()
                )));
            }
            return Ok(Bytes::new());
        }
        let path = self.object_path(key)?;
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_get_range", async move {
            store.get_range(&path, range).await.map_err(map_obj_err)
        })
        .await
    }

    async fn head(&self, key: &StorageKey) -> ApiResult<Option<StoredObjectMeta>> {
        let path = self.object_path(key)?;
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_head", async move {
            match store.head(&path).await {
                Ok(meta) => Ok(Some(StoredObjectMeta {
                    key: key.clone(),
                    size: meta.size,
                    sha256: None,
                    last_modified: Some(meta.last_modified),
                })),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(map_obj_err(e)),
            }
        })
        .await
    }

    async fn delete(&self, key: &StorageKey) -> ApiResult<()> {
        let path = self.object_path(key)?;
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_delete", async move {
            match store.delete(&path).await {
                Ok(()) => Ok(()),
                Err(object_store::Error::NotFound { .. }) => Ok(()),
                Err(e) => Err(map_obj_err(e)),
            }
        })
        .await
    }

    async fn copy(&self, from: &StorageKey, to: &StorageKey) -> ApiResult<()> {
        let src = self.object_path(from)?;
        let dst = self.object_path(to)?;
        let store = self.store.clone();
        with_timeout(self.timeouts.storage_op(), "s3_copy", async move {
            store.copy(&src, &dst).await.map_err(map_obj_err)
        })
        .await
    }

    async fn list_prefix(&self, prefix: &str) -> ApiResult<Vec<StoredObjectMeta>> {
        if prefix.starts_with('/') || prefix.contains('\0') || prefix.contains('\\') {
            return Err(ApiError::BadRequest(format!(
                "invalid S3 list prefix: {prefix}"
            )));
        }
        for seg in prefix.split('/') {
            if seg == "." || seg == ".." {
                return Err(ApiError::BadRequest(format!(
                    "path traversal in S3 list prefix: {prefix}"
                )));
            }
        }

        // `object_store::list` treats prefix as directory-segment prefix, so pass the
        // directory part (or full prefix if normalized) and filter exact string prefix.
        let dir_prefix = match prefix.rfind('/') {
            Some(idx) => &prefix[..idx],
            None => "",
        };
        let list_base = match (self.prefix.is_empty(), dir_prefix.is_empty()) {
            (true, true) => None,
            (false, true) => Some(ObjPath::parse(&self.prefix).map_err(|e| {
                ApiError::BadRequest(format!("invalid S3 prefix {}: {e}", self.prefix))
            })?),
            (true, false) => Some(ObjPath::parse(dir_prefix).map_err(|e| {
                ApiError::BadRequest(format!("invalid S3 list prefix {dir_prefix}: {e}"))
            })?),
            (false, false) => {
                let joined = format!("{}/{dir_prefix}", self.prefix);
                Some(ObjPath::parse(&joined).map_err(|e| {
                    ApiError::BadRequest(format!("invalid S3 list prefix {joined}: {e}"))
                })?)
            }
        };

        let store = self.store.clone();
        let prefix_owned = prefix.to_string();
        let this = self.clone();
        with_timeout(self.timeouts.storage_op(), "s3_list_prefix", async move {
            let metas: Vec<object_store::ObjectMeta> = store
                .list(list_base.as_ref())
                .try_collect()
                .await
                .map_err(map_obj_err)?;

            let mut out = Vec::new();
            for m in metas {
                if let Some(key) = this.strip_object_path(&m.location)
                    && key.as_str().starts_with(&prefix_owned)
                {
                    out.push(StoredObjectMeta {
                        key,
                        size: m.size,
                        sha256: None,
                        last_modified: Some(m.last_modified),
                    });
                }
            }
            out.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
            Ok(out)
        })
        .await
    }
}

fn map_obj_err(err: object_store::Error) -> ApiError {
    match err {
        object_store::Error::NotFound { path, .. } => {
            ApiError::NotFound(format!("object not found: {path}"))
        }
        object_store::Error::InvalidPath { source } => {
            ApiError::BadRequest(format!("invalid storage path: {source}"))
        }
        other => ApiError::Internal(format!("object store error: {other}")),
    }
}
