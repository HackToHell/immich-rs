use crate::hashing::sha256_bytes;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use immich_core::{with_timeout, ApiError, ApiResult, StorageBackend, StorageKey, StoredObjectMeta, TimeoutPolicy};
use sha2::{Digest, Sha256};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::ops::Range;
use std::path::{Path, PathBuf};
use uuid::Uuid;

const TMP_PREFIX: &str = ".immich-tmp-";

/// Local filesystem `StorageBackend` with strict canonicalized path containment
/// and atomic sibling-temp-file + rename writes.
#[derive(Debug, Clone)]
pub struct LocalFsBackend {
    canonical_root: PathBuf,
    timeouts: TimeoutPolicy,
}

impl LocalFsBackend {
    /// Create a new `LocalFsBackend` rooted at `root` (creating `root` if missing).
    pub fn new(root: PathBuf, timeouts: TimeoutPolicy) -> ApiResult<Self> {
        std::fs::create_dir_all(&root).map_err(|e| {
            ApiError::Internal(format!("failed to create storage root {}: {e}", root.display()))
        })?;
        let canonical_root = std::fs::canonicalize(&root).map_err(|e| {
            ApiError::Internal(format!("failed to canonicalize storage root {}: {e}", root.display()))
        })?;
        Ok(Self {
            canonical_root,
            timeouts,
        })
    }

    pub fn root(&self) -> &Path {
        &self.canonical_root
    }

    /// Stream-compute SHA-256 of a stored file under `TimeoutPolicy::storage_op()`.
    pub async fn compute_sha256(&self, key: &StorageKey) -> ApiResult<Vec<u8>> {
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_sha256", async move {
            tokio::task::spawn_blocking(move || this.compute_sha256_sync(&key))
                .await
                .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    fn compute_sha256_sync(&self, key: &StorageKey) -> ApiResult<Vec<u8>> {
        let target = self.resolve_path_sync(key, false)?;
        let mut file = std::fs::File::open(&target).map_err(|e| map_io_err(&e, key.as_str()))?;
        let mut hasher = Sha256::new();
        let mut buf = [0u8; 64 * 1024];
        loop {
            let n = file.read(&mut buf).map_err(|e| map_io_err(&e, key.as_str()))?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(hasher.finalize().to_vec())
    }

    /// Resolve a `StorageKey` to a path inside `canonical_root`, verifying every existing
    /// path component (and any symlink target) stays contained inside `canonical_root`.
    fn resolve_path_sync(&self, key: &StorageKey, create_parents: bool) -> ApiResult<PathBuf> {
        let segments: Vec<&str> = key.as_str().split('/').collect();
        if segments.is_empty() {
            return Err(ApiError::BadRequest("empty storage key".into()));
        }
        let mut cur = self.canonical_root.clone();

        for (idx, seg) in segments.iter().enumerate() {
            if seg.is_empty() || *seg == "." || *seg == ".." || seg.contains('\0') || seg.contains('\\') {
                return Err(ApiError::BadRequest(format!("invalid storage key segment: {seg}")));
            }
            let is_last = idx + 1 == segments.len();
            cur.push(seg);

            match std::fs::symlink_metadata(&cur) {
                Ok(meta) => {
                    if meta.file_type().is_symlink() {
                        let canon = std::fs::canonicalize(&cur).map_err(|_| {
                            ApiError::Forbidden(format!(
                                "dangling or escaping symlink in storage path: {}",
                                key.as_str()
                            ))
                        })?;
                        if !canon.starts_with(&self.canonical_root) {
                            return Err(ApiError::Forbidden(format!(
                                "symlink escapes storage root: {}",
                                key.as_str()
                            )));
                        }
                        if !is_last && !canon.is_dir() {
                            return Err(ApiError::BadRequest(format!(
                                "non-directory parent component in storage path: {}",
                                key.as_str()
                            )));
                        }
                    } else {
                        let canon = std::fs::canonicalize(&cur).map_err(|e| {
                            ApiError::Internal(format!("canonicalize {}: {e}", cur.display()))
                        })?;
                        if !canon.starts_with(&self.canonical_root) {
                            return Err(ApiError::Forbidden(format!(
                                "path escapes storage root: {}",
                                key.as_str()
                            )));
                        }
                        if !is_last && !meta.is_dir() {
                            return Err(ApiError::BadRequest(format!(
                                "non-directory parent component in storage path: {}",
                                key.as_str()
                            )));
                        }
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => {
                    if !is_last && create_parents {
                        match std::fs::create_dir(&cur) {
                            Ok(()) => {}
                            Err(ce) if ce.kind() == ErrorKind::AlreadyExists => {}
                            Err(ce) => {
                                return Err(ApiError::Internal(format!(
                                    "failed to create directory {}: {ce}",
                                    cur.display()
                                )));
                            }
                        }
                        let canon = std::fs::canonicalize(&cur).map_err(|ce| {
                            ApiError::Internal(format!("canonicalize {}: {ce}", cur.display()))
                        })?;
                        if !canon.starts_with(&self.canonical_root) {
                            return Err(ApiError::Forbidden(format!(
                                "created directory escapes storage root: {}",
                                key.as_str()
                            )));
                        }
                    }
                }
                Err(e) => {
                    return Err(ApiError::Internal(format!(
                        "stat failed on {}: {e}",
                        cur.display()
                    )));
                }
            }
        }

        Ok(cur)
    }

    fn resolve_prefix_dir_sync(&self, dir_rel: &str) -> ApiResult<Option<PathBuf>> {
        if dir_rel.is_empty() {
            return Ok(Some(self.canonical_root.clone()));
        }
        let mut cur = self.canonical_root.clone();
        for seg in dir_rel.split('/') {
            if seg.is_empty() || seg == "." || seg == ".." || seg.contains('\0') || seg.contains('\\') {
                return Err(ApiError::BadRequest(format!("invalid storage prefix: {dir_rel}")));
            }
            cur.push(seg);
            match std::fs::symlink_metadata(&cur) {
                Ok(meta) => {
                    let canon = std::fs::canonicalize(&cur).map_err(|_| {
                        ApiError::Forbidden(format!("invalid symlink in prefix: {dir_rel}"))
                    })?;
                    if !canon.starts_with(&self.canonical_root) {
                        return Err(ApiError::Forbidden(format!(
                            "prefix symlink escapes storage root: {dir_rel}"
                        )));
                    }
                    if !meta.is_dir() && !canon.is_dir() {
                        return Ok(None);
                    }
                }
                Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
                Err(e) => {
                    return Err(ApiError::Internal(format!(
                        "stat failed on prefix {}: {e}",
                        cur.display()
                    )));
                }
            }
        }
        Ok(Some(cur))
    }

    fn walk_dir_sync(
        &self,
        dir: &Path,
        prefix: &str,
        out: &mut Vec<StoredObjectMeta>,
    ) -> ApiResult<()> {
        let entries = match std::fs::read_dir(dir) {
            Ok(e) => e,
            Err(e) if e.kind() == ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(ApiError::Internal(format!(
                    "read_dir failed on {}: {e}",
                    dir.display()
                )));
            }
        };

        for entry in entries {
            let entry = entry.map_err(|e| ApiError::Internal(format!("dir entry error: {e}")))?;
            let path = entry.path();
            let file_name = entry.file_name();
            let name_str = file_name.to_string_lossy();
            if name_str.starts_with(TMP_PREFIX) {
                continue;
            }

            let meta = std::fs::symlink_metadata(&path)
                .map_err(|e| ApiError::Internal(format!("metadata failed on {}: {e}", path.display())))?;

            if meta.file_type().is_symlink() {
                // Skip symlinks (and reject escaping ones during direct access); never follow outside root
                let Ok(canon) = std::fs::canonicalize(&path) else {
                    continue;
                };
                if !canon.starts_with(&self.canonical_root) {
                    continue;
                }
                if canon.is_dir() {
                    self.walk_dir_sync(&canon, prefix, out)?;
                } else if canon.is_file() {
                    self.push_entry_if_matches(&path, &meta, prefix, out)?;
                }
            } else if meta.is_dir() {
                self.walk_dir_sync(&path, prefix, out)?;
            } else if meta.is_file() {
                self.push_entry_if_matches(&path, &meta, prefix, out)?;
            }
        }
        Ok(())
    }

    fn push_entry_if_matches(
        &self,
        path: &Path,
        meta: &std::fs::Metadata,
        prefix: &str,
        out: &mut Vec<StoredObjectMeta>,
    ) -> ApiResult<()> {
        let rel = path
            .strip_prefix(&self.canonical_root)
            .map_err(|e| ApiError::Internal(format!("strip_prefix error: {e}")))?;
        let rel_str = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().into_owned())
            .collect::<Vec<_>>()
            .join("/");
        if rel_str.starts_with(prefix)
            && let Ok(key) = StorageKey::parse(&rel_str)
        {
            let last_modified = meta.modified().ok().map(DateTime::<Utc>::from);
            out.push(StoredObjectMeta {
                key,
                size: meta.len(),
                sha256: None,
                last_modified,
            });
        }
        Ok(())
    }
}

#[async_trait]
impl StorageBackend for LocalFsBackend {
    fn backend_name(&self) -> &'static str {
        "local"
    }

    async fn put_bytes(&self, key: &StorageKey, data: Bytes) -> ApiResult<StoredObjectMeta> {
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_put_bytes", async move {
            tokio::task::spawn_blocking(move || {
                let target = this.resolve_path_sync(&key, true)?;
                let parent = target.parent().ok_or_else(|| {
                    ApiError::Internal("resolved storage path has no parent".into())
                })?;
                let tmp_path = parent.join(format!("{TMP_PREFIX}{}", Uuid::now_v7()));

                let write_res = (|| -> std::io::Result<()> {
                    let mut f = std::fs::File::create(&tmp_path)?;
                    f.write_all(&data)?;
                    f.sync_data()?;
                    drop(f);
                    std::fs::rename(&tmp_path, &target)?;
                    Ok(())
                })();

                if let Err(e) = write_res {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(ApiError::Internal(format!(
                        "atomic write failed for {}: {e}",
                        key.as_str()
                    )));
                }

                let meta = std::fs::metadata(&target).map_err(|e| map_io_err(&e, key.as_str()))?;
                let last_modified = meta.modified().ok().map(DateTime::<Utc>::from);
                let sha256 = sha256_bytes(&data);

                Ok(StoredObjectMeta {
                    key,
                    size: data.len() as u64,
                    sha256: Some(sha256),
                    last_modified,
                })
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    async fn get_bytes(&self, key: &StorageKey) -> ApiResult<Bytes> {
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_get_bytes", async move {
            tokio::task::spawn_blocking(move || {
                let target = this.resolve_path_sync(&key, false)?;
                let bytes = std::fs::read(&target).map_err(|e| map_io_err(&e, key.as_str()))?;
                Ok(Bytes::from(bytes))
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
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
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_get_range", async move {
            tokio::task::spawn_blocking(move || {
                let target = this.resolve_path_sync(&key, false)?;
                let mut file =
                    std::fs::File::open(&target).map_err(|e| map_io_err(&e, key.as_str()))?;
                let len = file
                    .metadata()
                    .map_err(|e| map_io_err(&e, key.as_str()))?
                    .len();
                let start = range.start.min(len);
                let end = range.end.min(len);
                let to_read = (end - start) as usize;
                if to_read == 0 {
                    return Ok(Bytes::new());
                }
                file.seek(SeekFrom::Start(start))
                    .map_err(|e| map_io_err(&e, key.as_str()))?;
                let mut buf = vec![0u8; to_read];
                file.read_exact(&mut buf)
                    .map_err(|e| map_io_err(&e, key.as_str()))?;
                Ok(Bytes::from(buf))
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    async fn head(&self, key: &StorageKey) -> ApiResult<Option<StoredObjectMeta>> {
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_head", async move {
            tokio::task::spawn_blocking(move || {
                let target = this.resolve_path_sync(&key, false)?;
                match std::fs::metadata(&target) {
                    Ok(meta) if meta.is_file() => {
                        let last_modified = meta.modified().ok().map(DateTime::<Utc>::from);
                        Ok(Some(StoredObjectMeta {
                            key,
                            size: meta.len(),
                            sha256: None,
                            last_modified,
                        }))
                    }
                    Ok(_) => Ok(None),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
                    Err(e) => Err(map_io_err(&e, key.as_str())),
                }
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    async fn delete(&self, key: &StorageKey) -> ApiResult<()> {
        let this = self.clone();
        let key = key.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_delete", async move {
            tokio::task::spawn_blocking(move || {
                let target = this.resolve_path_sync(&key, false)?;
                match std::fs::remove_file(&target) {
                    Ok(()) => Ok(()),
                    Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
                    Err(e) => Err(map_io_err(&e, key.as_str())),
                }
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    async fn copy(&self, from: &StorageKey, to: &StorageKey) -> ApiResult<()> {
        let this = self.clone();
        let from = from.clone();
        let to = to.clone();
        with_timeout(self.timeouts.storage_op(), "local_fs_copy", async move {
            tokio::task::spawn_blocking(move || {
                let src = this.resolve_path_sync(&from, false)?;
                let dst = this.resolve_path_sync(&to, true)?;
                let parent = dst.parent().ok_or_else(|| {
                    ApiError::Internal("resolved destination path has no parent".into())
                })?;
                let tmp_path = parent.join(format!("{TMP_PREFIX}{}", Uuid::now_v7()));

                let mut src_file =
                    std::fs::File::open(&src).map_err(|e| map_io_err(&e, from.as_str()))?;
                let copy_res = (|| -> std::io::Result<()> {
                    let mut dst_file = std::fs::File::create(&tmp_path)?;
                    std::io::copy(&mut src_file, &mut dst_file)?;
                    dst_file.sync_data()?;
                    drop(dst_file);
                    std::fs::rename(&tmp_path, &dst)?;
                    Ok(())
                })();

                if let Err(e) = copy_res {
                    let _ = std::fs::remove_file(&tmp_path);
                    return Err(ApiError::Internal(format!(
                        "copy {} -> {} failed: {e}",
                        from.as_str(),
                        to.as_str()
                    )));
                }
                Ok(())
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }

    async fn list_prefix(&self, prefix: &str) -> ApiResult<Vec<StoredObjectMeta>> {
        if prefix.starts_with('/') || prefix.contains('\0') || prefix.contains('\\') {
            return Err(ApiError::BadRequest(format!("invalid storage prefix: {prefix}")));
        }
        let this = self.clone();
        let prefix = prefix.to_string();
        with_timeout(self.timeouts.storage_op(), "local_fs_list_prefix", async move {
            tokio::task::spawn_blocking(move || {
                // Validate segments and determine starting directory
                let dir_part = match prefix.rfind('/') {
                    Some(idx) => &prefix[..idx],
                    None => "",
                };
                // Check trailing segment after last '/' for traversal too
                let tail = match prefix.rfind('/') {
                    Some(idx) => &prefix[idx + 1..],
                    None => &prefix[..],
                };
                if tail == "." || tail == ".." {
                    return Err(ApiError::BadRequest(format!(
                        "path traversal in storage prefix: {prefix}"
                    )));
                }

                let Some(start_dir) = this.resolve_prefix_dir_sync(dir_part)? else {
                    return Ok(Vec::new());
                };
                let mut out = Vec::new();
                this.walk_dir_sync(&start_dir, &prefix, &mut out)?;
                out.sort_by(|a, b| a.key.as_str().cmp(b.key.as_str()));
                Ok(out)
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))?
        })
        .await
    }
}

fn map_io_err(err: &std::io::Error, key: &str) -> ApiError {
    match err.kind() {
        ErrorKind::NotFound => ApiError::NotFound(format!("object not found: {key}")),
        ErrorKind::PermissionDenied => ApiError::Forbidden(format!("permission denied: {key}")),
        _ => ApiError::Internal(format!("storage I/O error for {key}: {err}")),
    }
}
