use bytes::Bytes;
use immich_core::{with_timeout, ApiError, ApiResult, AssetId, StorageBackend, StorageKey, TimeoutPolicy};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::{Cursor, Write};
use std::sync::Arc;
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

pub const DEFAULT_MAX_ARCHIVE_BYTES: u64 = 4 * 1024 * 1024 * 1024; // 4 GiB

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveEntry {
    pub archive_filename: String,
    pub storage_key: StorageKey,
    pub asset_id: Option<AssetId>,
    pub size_hint: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveChunkPlan {
    pub filename: String,
    pub total_size: u64,
    pub asset_ids: Vec<AssetId>,
    #[serde(skip)]
    pub entries: Vec<ArchiveEntry>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ArchiveInfo {
    pub total_size: u64,
    pub archives: Vec<ArchiveChunkPlan>,
}

/// ZIP archive planner (`/download/info`) and builder (`/download/archive`) with
/// bounded size limits, filename deduplication, traversal sanitization, and timeout enforcement.
#[derive(Clone)]
pub struct ArchiveBuilder {
    storage: Arc<dyn StorageBackend>,
    timeouts: TimeoutPolicy,
    max_archive_bytes: u64,
    compression: CompressionMethod,
}

impl ArchiveBuilder {
    pub fn new(storage: Arc<dyn StorageBackend>, timeouts: TimeoutPolicy) -> Self {
        Self {
            storage,
            timeouts,
            max_archive_bytes: DEFAULT_MAX_ARCHIVE_BYTES,
            compression: CompressionMethod::Stored,
        }
    }

    #[must_use]
    pub fn with_max_archive_bytes(mut self, max_archive_bytes: u64) -> Self {
        self.max_archive_bytes = max_archive_bytes;
        self
    }

    #[must_use]
    pub fn with_compression(mut self, compression: CompressionMethod) -> Self {
        self.compression = compression;
        self
    }

    /// Compute total size and chunked ZIP plan matching Immich `/download/info`.
    pub async fn plan_archives(
        &self,
        entries: Vec<ArchiveEntry>,
        archive_size_bytes: u64,
    ) -> ApiResult<ArchiveInfo> {
        let effective_chunk_limit = if archive_size_bytes == 0 {
            self.max_archive_bytes
        } else {
            archive_size_bytes.min(self.max_archive_bytes)
        };

        let mut resolved = Vec::with_capacity(entries.len());
        let mut total_size = 0u64;

        for mut entry in entries {
            let size = match entry.size_hint {
                Some(sz) => sz,
                None => {
                    let meta = self.storage.head(&entry.storage_key).await?.ok_or_else(|| {
                        ApiError::NotFound(format!(
                            "archive entry not found: {}",
                            entry.storage_key.as_str()
                        ))
                    })?;
                    meta.size
                }
            };
            entry.size_hint = Some(size);
            total_size = total_size
                .checked_add(size)
                .ok_or_else(|| ApiError::PayloadTooLarge("archive total size overflow".into()))?;
            resolved.push((entry, size));
        }

        let mut archives: Vec<ArchiveChunkPlan> = Vec::new();
        let mut current_entries: Vec<ArchiveEntry> = Vec::new();
        let mut current_asset_ids: Vec<AssetId> = Vec::new();
        let mut current_size = 0u64;

        for (entry, size) in resolved {
            if size > self.max_archive_bytes {
                return Err(ApiError::PayloadTooLarge(format!(
                    "entry {} ({size} bytes) exceeds maximum archive size ({} bytes)",
                    entry.archive_filename, self.max_archive_bytes
                )));
            }

            if !current_entries.is_empty()
                && current_size.saturating_add(size) > effective_chunk_limit
            {
                let idx = archives.len() + 1;
                archives.push(ArchiveChunkPlan {
                    filename: format!("immich-archive-{idx}.zip"),
                    total_size: current_size,
                    asset_ids: std::mem::take(&mut current_asset_ids),
                    entries: std::mem::take(&mut current_entries),
                });
                current_size = 0;
            }

            if let Some(aid) = entry.asset_id {
                current_asset_ids.push(aid);
            }
            current_entries.push(entry);
            current_size += size;
        }

        if !current_entries.is_empty() {
            let idx = archives.len() + 1;
            let filename = if archives.is_empty() {
                "immich-archive.zip".to_string()
            } else {
                format!("immich-archive-{idx}.zip")
            };
            archives.push(ArchiveChunkPlan {
                filename,
                total_size: current_size,
                asset_ids: current_asset_ids,
                entries: current_entries,
            });
        }

        Ok(ArchiveInfo {
            total_size,
            archives,
        })
    }

    pub async fn build_chunk(&self, plan: &ArchiveChunkPlan) -> ApiResult<Bytes> {
        self.build_zip_bytes(&plan.entries).await
    }

    /// Fetch entries from `StorageBackend` and pack them into a ZIP archive in memory,
    /// enforcing `max_archive_bytes` and `TimeoutPolicy::storage_op()`.
    pub async fn build_zip_bytes(&self, entries: &[ArchiveEntry]) -> ApiResult<Bytes> {
        let storage = self.storage.clone();
        let max_bytes = self.max_archive_bytes;
        let compression = self.compression;
        let entries_owned = entries.to_vec();

        with_timeout(self.timeouts.storage_op(), "archive_build_zip", async move {
            let mut collected: Vec<(String, Bytes)> = Vec::with_capacity(entries_owned.len());
            let mut used_names: HashSet<String> = HashSet::with_capacity(entries_owned.len());
            let mut accumulated_bytes = 0u64;

            for entry in &entries_owned {
                if let Some(hint) = entry.size_hint
                    && accumulated_bytes.saturating_add(hint) > max_bytes
                {
                    return Err(ApiError::PayloadTooLarge(format!(
                        "archive exceeds max size limit ({max_bytes} bytes)"
                    )));
                }

                let data = storage.get_bytes(&entry.storage_key).await?;
                accumulated_bytes = accumulated_bytes
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| ApiError::PayloadTooLarge("archive size overflow".into()))?;
                if accumulated_bytes > max_bytes {
                    return Err(ApiError::PayloadTooLarge(format!(
                        "archive exceeds max size limit ({max_bytes} bytes)"
                    )));
                }

                let safe_name = unique_archive_name(&entry.archive_filename, &mut used_names);
                collected.push((safe_name, data));
            }

            let zip_bytes = tokio::task::spawn_blocking(move || -> ApiResult<Vec<u8>> {
                let estimated = usize::try_from(accumulated_bytes)
                    .unwrap_or(1024 * 1024)
                    .saturating_add(collected.len() * 128 + 256);
                let cursor = Cursor::new(Vec::with_capacity(estimated));
                let mut writer = ZipWriter::new(cursor);
                let opts = SimpleFileOptions::default().compression_method(compression);

                for (name, data) in collected {
                    writer
                        .start_file(name, opts)
                        .map_err(|e| ApiError::Internal(format!("zip start_file error: {e}")))?;
                    writer
                        .write_all(&data)
                        .map_err(|e| ApiError::Internal(format!("zip write error: {e}")))?;
                }

                let cursor = writer
                    .finish()
                    .map_err(|e| ApiError::Internal(format!("zip finish error: {e}")))?;
                Ok(cursor.into_inner())
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))??;

            Ok(Bytes::from(zip_bytes))
        })
        .await
    }

    /// Pack pre-loaded `(archive_filename, bytes)` entries into a ZIP archive, supporting both
    /// managed storage objects and external-library files under the same size/timeout bounds.
    pub async fn build_zip_from_raw(&self, entries: Vec<(String, Bytes)>) -> ApiResult<Bytes> {
        let max_bytes = self.max_archive_bytes;
        let compression = self.compression;

        with_timeout(self.timeouts.storage_op(), "archive_build_zip_raw", async move {
            let mut collected: Vec<(String, Bytes)> = Vec::with_capacity(entries.len());
            let mut used_names: HashSet<String> = HashSet::with_capacity(entries.len());
            let mut accumulated_bytes = 0u64;

            for (filename, data) in entries {
                accumulated_bytes = accumulated_bytes
                    .checked_add(data.len() as u64)
                    .ok_or_else(|| ApiError::PayloadTooLarge("archive size overflow".into()))?;
                if accumulated_bytes > max_bytes {
                    return Err(ApiError::PayloadTooLarge(format!(
                        "archive exceeds max size limit ({max_bytes} bytes)"
                    )));
                }
                let safe_name = unique_archive_name(&filename, &mut used_names);
                collected.push((safe_name, data));
            }

            let zip_bytes = tokio::task::spawn_blocking(move || -> ApiResult<Vec<u8>> {
                let estimated = usize::try_from(accumulated_bytes)
                    .unwrap_or(1024 * 1024)
                    .saturating_add(collected.len() * 128 + 256);
                let cursor = Cursor::new(Vec::with_capacity(estimated));
                let mut writer = ZipWriter::new(cursor);
                let opts = SimpleFileOptions::default().compression_method(compression);

                for (name, data) in collected {
                    writer
                        .start_file(name, opts)
                        .map_err(|e| ApiError::Internal(format!("zip start_file error: {e}")))?;
                    writer
                        .write_all(&data)
                        .map_err(|e| ApiError::Internal(format!("zip write error: {e}")))?;
                }

                let cursor = writer
                    .finish()
                    .map_err(|e| ApiError::Internal(format!("zip finish error: {e}")))?;
                Ok(cursor.into_inner())
            })
            .await
            .map_err(|e| ApiError::Internal(format!("spawn_blocking join error: {e}")))??;

            Ok(Bytes::from(zip_bytes))
        })
        .await
    }
}

fn sanitize_archive_filename(raw: &str) -> String {
    let normalized = raw.replace('\\', "/");
    let parts: Vec<&str> = normalized
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .collect();
    if parts.is_empty() {
        "file".to_string()
    } else {
        parts.join("/")
    }
}

fn unique_archive_name(raw: &str, used: &mut HashSet<String>) -> String {
    let base = sanitize_archive_filename(raw);
    if used.insert(base.clone()) {
        return base;
    }

    let (stem, ext) = match base.rfind('.') {
        Some(idx) if !base[idx..].contains('/') => (&base[..idx], &base[idx..]),
        _ => (base.as_str(), ""),
    };

    let mut counter = 1usize;
    loop {
        let candidate = format!("{stem} ({counter}){ext}");
        if used.insert(candidate.clone()) {
            return candidate;
        }
        counter += 1;
    }
}
