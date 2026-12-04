use chrono::{DateTime, Utc};
use globset::{Glob, GlobSet, GlobSetBuilder};
use immich_core::{
    with_timeout, ApiError, ApiResult, AssetId, AssetIngest, AssetType, Clock, Job, LibraryId,
    Permission, Principal, StagedUpload, StorageKey, SystemClock, TimeoutPolicy, UserId,
};
use immich_db::{Db, JobQueue};
use notify::{Event, EventKind, RecommendedWatcher, RecursiveMode, Watcher};
use serde::{Deserialize, Serialize};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateLibraryDto {
    pub owner_id: Option<UserId>,
    pub name: String,
    #[serde(default)]
    pub import_paths: Vec<String>,
    #[serde(default)]
    pub exclusion_patterns: Vec<String>,
    #[serde(default)]
    pub is_read_only: bool,
    #[serde(default = "default_watch_enabled")]
    pub watch_enabled: bool,
}

fn default_watch_enabled() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateLibraryDto {
    pub name: Option<String>,
    pub import_paths: Option<Vec<String>>,
    pub exclusion_patterns: Option<Vec<String>>,
    pub is_read_only: Option<bool>,
    pub watch_enabled: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LibraryResponseDto {
    pub id: LibraryId,
    pub owner_id: UserId,
    pub name: String,
    pub import_paths: Vec<String>,
    pub exclusion_patterns: Vec<String>,
    pub is_read_only: bool,
    pub watch_enabled: bool,
    pub asset_count: i64,
    pub refreshed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LibraryStatsDto {
    pub photos: i64,
    pub videos: i64,
    pub total: i64,
    pub usage: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidateLibraryDto {
    pub import_paths: Option<Vec<String>>,
    pub exclusion_patterns: Option<Vec<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidatePathResult {
    pub import_path: String,
    pub is_valid: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidateLibraryResponseDto {
    pub import_paths: Vec<ValidatePathResult>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct LibraryScanResult {
    pub scanned: u64,
    pub imported: u64,
    pub duplicates: u64,
    pub updated: u64,
    pub offline: u64,
    pub errors: Vec<String>,
}

#[derive(Clone)]
pub struct LibraryService {
    db: Db,
    jobs: JobQueue,
    clock: Arc<dyn Clock>,
    scan_timeout: Duration,
}

impl LibraryService {
    pub fn new(db: Db, jobs: JobQueue, clock: Arc<dyn Clock>, timeouts: &TimeoutPolicy) -> Self {
        Self {
            db,
            jobs,
            clock,
            scan_timeout: Duration::from_millis(timeouts.db_long_op_ms),
        }
    }

    pub fn with_system_clock(db: Db, jobs: JobQueue) -> Self {
        let timeouts = db.timeouts().clone();
        Self::new(db, jobs, Arc::new(SystemClock), &timeouts)
    }

    pub fn with_scan_timeout(mut self, timeout: Duration) -> Self {
        self.scan_timeout = timeout;
        self
    }

    pub async fn create(
        &self,
        principal: &Principal,
        req: CreateLibraryDto,
    ) -> ApiResult<LibraryResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create libraries".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryCreate) {
            return Err(ApiError::Forbidden(
                "missing library.create permission".into(),
            ));
        }
        let target_owner = req.owner_id.unwrap_or(principal.user_id);
        if target_owner != principal.user_id && !principal.is_admin {
            return Err(ApiError::Forbidden(
                "only admins can create libraries for other users".into(),
            ));
        }
        if req.name.trim().is_empty() {
            return Err(ApiError::BadRequest("library name cannot be empty".into()));
        }
        compile_glob_set(&req.exclusion_patterns)?;

        let id = LibraryId::new();
        let row = sqlx::query(
            "INSERT INTO libraries (id, owner_id, name, import_paths, exclusion_patterns, is_read_only, watch_enabled)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             RETURNING id, owner_id, name, import_paths, exclusion_patterns, is_read_only,
                       watch_enabled, refreshed_at, created_at, updated_at",
        )
        .bind(id.into_inner())
        .bind(target_owner.into_inner())
        .bind(req.name.trim())
        .bind(&req.import_paths)
        .bind(&req.exclusion_patterns)
        .bind(req.is_read_only)
        .bind(req.watch_enabled)
        .fetch_one(self.db.pool())
        .await?;

        Ok(row_to_library_dto(&row, 0))
    }

    pub async fn list(&self, principal: &Principal) -> ApiResult<Vec<LibraryResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list libraries".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryRead) {
            return Err(ApiError::Forbidden("missing library.read permission".into()));
        }

        let uid = principal.user_id.into_inner();
        let rows = sqlx::query(
            "SELECT l.id, l.owner_id, l.name, l.import_paths, l.exclusion_patterns,
                    l.is_read_only, l.watch_enabled, l.refreshed_at, l.created_at, l.updated_at,
                    (SELECT COUNT(*) FROM assets a WHERE a.library_id = l.id AND a.status <> 'deleted') AS asset_count
               FROM libraries l
              WHERE l.deleted_at IS NULL
                AND (
                    l.owner_id = $1
                    OR EXISTS (
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.library_id = l.id
                           AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
                           AND (
                               rg.grantee_user_id = $1
                               OR EXISTS (
                                   SELECT 1 FROM user_group_members ugm
                                    WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $1
                               )
                           )
                    )
                )
              ORDER BY l.created_at ASC",
        )
        .bind(uid)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .iter()
            .map(|r| row_to_library_dto(r, r.get("asset_count")))
            .collect())
    }

    pub async fn get(
        &self,
        principal: &Principal,
        library_id: LibraryId,
    ) -> ApiResult<LibraryResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot read libraries".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryRead) {
            return Err(ApiError::Forbidden("missing library.read permission".into()));
        }

        let uid = principal.user_id.into_inner();
        let row = sqlx::query(
            "SELECT l.id, l.owner_id, l.name, l.import_paths, l.exclusion_patterns,
                    l.is_read_only, l.watch_enabled, l.refreshed_at, l.created_at, l.updated_at,
                    (SELECT COUNT(*) FROM assets a WHERE a.library_id = l.id AND a.status <> 'deleted') AS asset_count
               FROM libraries l
              WHERE l.id = $1
                AND l.deleted_at IS NULL
                AND (
                    l.owner_id = $2
                    OR EXISTS (
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.library_id = l.id
                           AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS (
                                   SELECT 1 FROM user_group_members ugm
                                    WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
        )
        .bind(library_id.into_inner())
        .bind(uid)
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Library not found".into()))?;

        Ok(row_to_library_dto(&row, row.get("asset_count")))
    }

    pub async fn update(
        &self,
        principal: &Principal,
        library_id: LibraryId,
        req: UpdateLibraryDto,
    ) -> ApiResult<LibraryResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update libraries".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryUpdate) {
            return Err(ApiError::Forbidden(
                "missing library.update permission".into(),
            ));
        }
        if let Some(ref patterns) = req.exclusion_patterns {
            compile_glob_set(patterns)?;
        }
        if let Some(ref name) = req.name
            && name.trim().is_empty()
        {
            return Err(ApiError::BadRequest("library name cannot be empty".into()));
        }

        let existing = self.ensure_owned_library(principal, library_id).await?;
        let new_name = req
            .name
            .map(|n| n.trim().to_string())
            .unwrap_or(existing.name);
        let new_import = req.import_paths.unwrap_or(existing.import_paths);
        let new_excl = req.exclusion_patterns.unwrap_or(existing.exclusion_patterns);
        let new_ro = req.is_read_only.unwrap_or(existing.is_read_only);
        let new_watch = req.watch_enabled.unwrap_or(existing.watch_enabled);

        let row = sqlx::query(
            "UPDATE libraries
                SET name = $2,
                    import_paths = $3,
                    exclusion_patterns = $4,
                    is_read_only = $5,
                    watch_enabled = $6
              WHERE id = $1
             RETURNING id, owner_id, name, import_paths, exclusion_patterns, is_read_only,
                       watch_enabled, refreshed_at, created_at, updated_at",
        )
        .bind(library_id.into_inner())
        .bind(new_name)
        .bind(&new_import)
        .bind(&new_excl)
        .bind(new_ro)
        .bind(new_watch)
        .fetch_one(self.db.pool())
        .await?;

        Ok(row_to_library_dto(&row, existing.asset_count))
    }

    pub async fn delete(&self, principal: &Principal, library_id: LibraryId) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete libraries".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryDelete) {
            return Err(ApiError::Forbidden(
                "missing library.delete permission".into(),
            ));
        }

        let lib = self.ensure_owned_library(principal, library_id).await?;
        let mut tx = self.db.begin().await?;

        let freed: i64 = sqlx::query_scalar(
            "SELECT COALESCE(SUM(file_size_in_bytes), 0)::bigint FROM assets WHERE library_id = $1",
        )
        .bind(library_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        sqlx::query("DELETE FROM libraries WHERE id = $1")
            .bind(library_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        if freed > 0 {
            sqlx::query(
                "UPDATE users
                    SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                  WHERE id = $1",
            )
            .bind(lib.owner_id.into_inner())
            .bind(freed)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn statistics(
        &self,
        principal: &Principal,
        library_id: LibraryId,
    ) -> ApiResult<LibraryStatsDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot read library statistics".into(),
            ));
        }
        if !principal.has_permission(Permission::LibraryStatistics) {
            return Err(ApiError::Forbidden(
                "missing library.statistics permission".into(),
            ));
        }
        let _ = self.get(principal, library_id).await?;

        let row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE type = 'IMAGE')::bigint AS photos,
                COUNT(*) FILTER (WHERE type = 'VIDEO')::bigint AS videos,
                COUNT(*)::bigint AS total,
                COALESCE(SUM(file_size_in_bytes), 0)::bigint AS usage
               FROM assets
              WHERE library_id = $1 AND status <> 'deleted'",
        )
        .bind(library_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;

        Ok(LibraryStatsDto {
            photos: row.get("photos"),
            videos: row.get("videos"),
            total: row.get("total"),
            usage: row.get("usage"),
        })
    }

    pub async fn validate_paths(
        &self,
        principal: &Principal,
        library_id: LibraryId,
        req: ValidateLibraryDto,
    ) -> ApiResult<ValidateLibraryResponseDto> {
        let lib = self.ensure_owned_library(principal, library_id).await?;

        let patterns = req.exclusion_patterns.unwrap_or(lib.exclusion_patterns);
        compile_glob_set(&patterns)?;

        let paths = req.import_paths.unwrap_or(lib.import_paths);
        let mut results = Vec::with_capacity(paths.len());

        for p in paths {
            let trimmed = p.trim();
            if trimmed.is_empty() {
                results.push(ValidatePathResult {
                    import_path: p,
                    is_valid: false,
                    message: Some("import path cannot be empty".into()),
                });
                continue;
            }
            let path = Path::new(trimmed);
            match tokio::fs::canonicalize(path).await {
                Ok(canon) => match tokio::fs::metadata(&canon).await {
                    Ok(meta) if meta.is_dir() => match tokio::fs::read_dir(&canon).await {
                        Ok(_) => results.push(ValidatePathResult {
                            import_path: p,
                            is_valid: true,
                            message: None,
                        }),
                        Err(e) => results.push(ValidatePathResult {
                            import_path: p,
                            is_valid: false,
                            message: Some(format!("directory is not readable: {e}")),
                        }),
                    },
                    Ok(_) => results.push(ValidatePathResult {
                        import_path: p,
                        is_valid: false,
                        message: Some("path is not a directory".into()),
                    }),
                    Err(e) => results.push(ValidatePathResult {
                        import_path: p,
                        is_valid: false,
                        message: Some(format!("failed to stat directory: {e}")),
                    }),
                },
                Err(e) => results.push(ValidatePathResult {
                    import_path: p,
                    is_valid: false,
                    message: Some(format!("path does not exist or cannot be resolved: {e}")),
                }),
            }
        }

        Ok(ValidateLibraryResponseDto {
            import_paths: results,
        })
    }

    pub async fn scan_library(
        &self,
        principal: &Principal,
        library_id: LibraryId,
        force_refresh: bool,
        ingest: &dyn AssetIngest,
    ) -> ApiResult<LibraryScanResult> {
        let lib = self.ensure_owned_library(principal, library_id).await?;
        let glob_set = compile_glob_set(&lib.exclusion_patterns)?;

        let import_paths = lib.import_paths.clone();
        let discovered = with_timeout(self.scan_timeout, "library_walk", async move {
            walk_import_paths(&import_paths, &glob_set).await
        })
        .await?;

        // Load existing assets in this library
        let existing_rows = sqlx::query(
            "SELECT id, original_path, file_size_in_bytes, file_modified_at, is_offline, checksum_sha1
               FROM assets
              WHERE library_id = $1 AND status <> 'deleted'",
        )
        .bind(library_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        struct ExistingAssetRow {
            id: Uuid,
            file_size: i64,
            file_modified_at: DateTime<Utc>,
            is_offline: bool,
            checksum_sha1: Vec<u8>,
        }

        let mut existing_by_path: HashMap<String, ExistingAssetRow> = HashMap::new();
        for r in existing_rows {
            let path: String = r.get("original_path");
            existing_by_path.insert(
                path,
                ExistingAssetRow {
                    id: r.get("id"),
                    file_size: r.get("file_size_in_bytes"),
                    file_modified_at: r.get("file_modified_at"),
                    is_offline: r.get("is_offline"),
                    checksum_sha1: r.get("checksum_sha1"),
                },
            );
        }

        let mut result = LibraryScanResult {
            scanned: discovered.files.len() as u64,
            errors: discovered.errors,
            ..Default::default()
        };

        let mut seen_paths = HashSet::with_capacity(discovered.files.len());
        let mut reactivate_ids: Vec<Uuid> = Vec::new();

        for file in discovered.files {
            seen_paths.insert(file.canonical_path.clone());

            if let Some(existing) = existing_by_path.get(&file.canonical_path) {
                let mtime_unchanged =
                    (existing.file_modified_at.timestamp() - file.modified_at.timestamp()).abs() == 0;
                if !force_refresh && existing.file_size == file.size && mtime_unchanged {
                    if existing.is_offline {
                        reactivate_ids.push(existing.id);
                    }
                    continue;
                }

                // Re-hash modified / force-refreshed file
                let (sha1_bytes, sha256_bytes) = match hash_file_streaming(&file.disk_path).await {
                    Ok(h) => h,
                    Err(e) => {
                        result.errors.push(format!("{}: {e}", file.canonical_path));
                        continue;
                    }
                };

                let asset_id = AssetId::from_uuid(existing.id);
                if sha1_bytes != existing.checksum_sha1 || file.size != existing.file_size || force_refresh {
                    let delta = file.size - existing.file_size;
                    let mut tx = self.db.begin().await?;
                    sqlx::query(
                        "UPDATE assets
                            SET checksum_sha1 = $2,
                                checksum_sha256 = $3,
                                file_size_in_bytes = $4,
                                file_modified_at = $5,
                                is_offline = false
                          WHERE id = $1",
                    )
                    .bind(existing.id)
                    .bind(&sha1_bytes)
                    .bind(&sha256_bytes)
                    .bind(file.size)
                    .bind(file.modified_at)
                    .execute(tx.as_conn())
                    .await?;

                    if delta != 0 {
                        sqlx::query(
                            "UPDATE users
                                SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes + $2)
                              WHERE id = $1",
                        )
                        .bind(lib.owner_id.into_inner())
                        .bind(delta)
                        .execute(tx.as_conn())
                        .await?;
                    }

                    self.jobs
                        .enqueue(&mut tx, &Job::ExtractMetadata { asset_id, force: true }, 0, None)
                        .await?;
                    self.jobs
                        .enqueue(&mut tx, &Job::GenerateThumbnails { asset_id, force: true }, 0, None)
                        .await?;
                    tx.commit().await?;
                    result.updated += 1;
                } else if existing.is_offline {
                    reactivate_ids.push(existing.id);
                }
                continue;
            }

            // New file: hash and ingest via AssetIngest with library_id = Some(library_id)
            let (sha1_bytes, sha256_bytes) = match hash_file_streaming(&file.disk_path).await {
                Ok(h) => h,
                Err(e) => {
                    result.errors.push(format!("{}: {e}", file.canonical_path));
                    continue;
                }
            };

            let rel_sanitized = sanitize_relative_storage_key(library_id, &file.relative_path);
            let storage_key = match StorageKey::parse(&rel_sanitized) {
                Ok(k) => k,
                Err(e) => {
                    result.errors.push(format!("{}: {e}", file.canonical_path));
                    continue;
                }
            };

            let staged = StagedUpload {
                storage_key,
                original_file_name: file.file_name.clone(),
                mime_type: file.mime_type.clone(),
                asset_type: file.asset_type,
                file_size_in_bytes: file.size,
                checksum_sha1: sha1_bytes,
                checksum_sha256: sha256_bytes,
                device_asset_id: file.canonical_path.clone(),
                device_id: format!("library:{library_id}"),
                file_created_at: file.created_at,
                file_modified_at: file.modified_at,
                library_id: Some(library_id),
                is_favorite: false,
                duration_ms: None,
                live_photo_video_id: None,
            };

            match ingest.ingest(principal, staged).await {
                Ok(outcome) => {
                    if outcome.status == "duplicate" {
                        result.duplicates += 1;
                    } else {
                        // Store canonical disk path on the external asset row so offline/folder tracking matches disk
                        sqlx::query("UPDATE assets SET original_path = $2, is_external = true WHERE id = $1")
                            .bind(outcome.id.into_inner())
                            .bind(&file.canonical_path)
                            .execute(self.db.pool())
                            .await?;
                        result.imported += 1;
                    }
                }
                Err(e) => {
                    result.errors.push(format!("{}: {e}", file.canonical_path));
                }
            }
        }

        if !reactivate_ids.is_empty() {
            sqlx::query("UPDATE assets SET is_offline = false WHERE id = ANY($1)")
                .bind(&reactivate_ids)
                .execute(self.db.pool())
                .await?;
        }

        // Mark missing assets as offline (only for import paths that were accessible)
        let mut offline_ids = Vec::new();
        for (path, row) in &existing_by_path {
            if !seen_paths.contains(path) && !row.is_offline {
                offline_ids.push(row.id);
            }
        }
        if !offline_ids.is_empty() {
            let res = sqlx::query("UPDATE assets SET is_offline = true WHERE id = ANY($1)")
                .bind(&offline_ids)
                .execute(self.db.pool())
                .await?;
            result.offline = res.rows_affected();
        }

        sqlx::query("UPDATE libraries SET refreshed_at = $2 WHERE id = $1")
            .bind(library_id.into_inner())
            .bind(self.clock.now())
            .execute(self.db.pool())
            .await?;

        Ok(result)
    }

    async fn ensure_owned_library(
        &self,
        principal: &Principal,
        library_id: LibraryId,
    ) -> ApiResult<LibraryResponseDto> {
        let lib = self.get(principal, library_id).await?;
        if lib.owner_id != principal.user_id && !principal.is_admin {
            return Err(ApiError::Forbidden(
                "only the library owner can perform this operation".into(),
            ));
        }
        Ok(lib)
    }
}

/// Real-time external library directory watcher backed by `notify`.
/// Emits `Job::LibraryScan` (`JobName::LibrarySyncFiles`) into PostgreSQL `JobQueue` on file changes.
pub struct LibraryWatcher {
    db: Db,
    jobs: JobQueue,
    watcher: Arc<Mutex<RecommendedWatcher>>,
    watched: Arc<Mutex<HashMap<LibraryId, WatchedLibraryMeta>>>,
    task_handle: Mutex<Option<tokio::task::JoinHandle<()>>>,
}

#[derive(Clone)]
struct WatchedLibraryMeta {
    paths: Vec<PathBuf>,
    exclusions: GlobSet,
}

impl LibraryWatcher {
    pub fn start(db: Db, jobs: JobQueue) -> ApiResult<Self> {
        let (tx, mut rx) = mpsc::unbounded_channel::<PathBuf>();
        let watched: Arc<Mutex<HashMap<LibraryId, WatchedLibraryMeta>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let watched_for_task = Arc::clone(&watched);
        let jobs_for_task = jobs.clone();

        let watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(ev) = res {
                let relevant = matches!(
                    ev.kind,
                    EventKind::Create(_) | EventKind::Modify(_) | EventKind::Remove(_)
                );
                if relevant {
                    for path in ev.paths {
                        let _ = tx.send(path);
                    }
                }
            }
        })
        .map_err(|e| ApiError::Internal(format!("failed to create notify watcher: {e}")))?;

        let handle = tokio::spawn(async move {
            while let Some(changed_path) = rx.recv().await {
                let mut matched_libs = Vec::new();
                if let Ok(guard) = watched_for_task.lock() {
                    for (&lib_id, meta) in guard.iter() {
                        for root in &meta.paths {
                            if changed_path.starts_with(root) {
                                let rel = changed_path.strip_prefix(root).unwrap_or(&changed_path);
                                if !is_excluded(&meta.exclusions, rel, &changed_path) {
                                    matched_libs.push(lib_id);
                                }
                                break;
                            }
                        }
                    }
                }

                for lib_id in matched_libs {
                    let job = Job::LibraryScan {
                        library_id: lib_id,
                        force: false,
                    };
                    if let Err(e) = jobs_for_task.enqueue_now(&job, 0, None).await {
                        tracing::warn!(error = %e, %lib_id, "failed to enqueue LibrarySyncFiles job");
                    }
                }
            }
        });

        Ok(Self {
            db,
            jobs,
            watcher: Arc::new(Mutex::new(watcher)),
            watched,
            task_handle: Mutex::new(Some(handle)),
        })
    }

    pub fn watch_library(
        &self,
        library_id: LibraryId,
        import_paths: &[String],
        exclusion_patterns: &[String],
    ) -> ApiResult<()> {
        let exclusions = compile_glob_set(exclusion_patterns)?;
        let mut canonical_paths = Vec::new();
        {
            let mut w = self
                .watcher
                .lock()
                .map_err(|_| ApiError::Internal("watcher lock poisoned".into()))?;
            for raw in import_paths {
                let p = Path::new(raw);
                if p.is_dir() {
                    let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
                    w.watch(&canon, RecursiveMode::Recursive).map_err(|e| {
                        ApiError::Internal(format!("failed to watch {}: {e}", canon.display()))
                    })?;
                    canonical_paths.push(canon);
                }
            }
        }
        if let Ok(mut map) = self.watched.lock() {
            map.insert(
                library_id,
                WatchedLibraryMeta {
                    paths: canonical_paths,
                    exclusions,
                },
            );
        }
        Ok(())
    }

    pub fn unwatch_library(&self, library_id: LibraryId) -> ApiResult<()> {
        let old = self
            .watched
            .lock()
            .map_err(|_| ApiError::Internal("watched map poisoned".into()))?
            .remove(&library_id);
        if let Some(meta) = old
            && let Ok(mut w) = self.watcher.lock()
        {
            for p in meta.paths {
                let _ = w.unwatch(&p);
            }
        }
        Ok(())
    }

    pub async fn sync_all_enabled(&self) -> ApiResult<usize> {
        let rows = sqlx::query(
            "SELECT id, import_paths, exclusion_patterns
               FROM libraries
              WHERE deleted_at IS NULL AND watch_enabled = true",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut count = 0usize;
        for row in rows {
            let id = LibraryId::from_uuid(row.get("id"));
            let import_paths: Vec<String> = row.get("import_paths");
            let exclusion_patterns: Vec<String> = row.get("exclusion_patterns");
            self.watch_library(id, &import_paths, &exclusion_patterns)?;
            count += 1;
        }
        Ok(count)
    }

    pub fn jobs(&self) -> &JobQueue {
        &self.jobs
    }

    pub fn stop(&self) {
        if let Ok(mut guard) = self.task_handle.lock()
            && let Some(h) = guard.take()
        {
            h.abort();
        }
    }
}

impl Drop for LibraryWatcher {
    fn drop(&mut self) {
        self.stop();
    }
}

struct DiscoveredFile {
    disk_path: PathBuf,
    canonical_path: String,
    relative_path: String,
    file_name: String,
    size: i64,
    created_at: DateTime<Utc>,
    modified_at: DateTime<Utc>,
    asset_type: AssetType,
    mime_type: Option<String>,
}

struct WalkResult {
    files: Vec<DiscoveredFile>,
    errors: Vec<String>,
}

async fn walk_import_paths(import_paths: &[String], exclusions: &GlobSet) -> ApiResult<WalkResult> {
    let mut files = Vec::new();
    let mut errors = Vec::new();
    let mut visited_dirs: HashSet<PathBuf> = HashSet::new();

    for raw_root in import_paths {
        let root_path = Path::new(raw_root);
        let canon_root = match tokio::fs::canonicalize(root_path).await {
            Ok(p) => p,
            Err(e) => {
                errors.push(format!("{raw_root}: {e}"));
                continue;
            }
        };
        let meta = match tokio::fs::metadata(&canon_root).await {
            Ok(m) if m.is_dir() => m,
            Ok(_) => {
                errors.push(format!("{raw_root}: not a directory"));
                continue;
            }
            Err(e) => {
                errors.push(format!("{raw_root}: {e}"));
                continue;
            }
        };
        let _ = meta;

        let mut stack = vec![canon_root.clone()];
        while let Some(dir) = stack.pop() {
            if !visited_dirs.insert(dir.clone()) {
                continue;
            }
            let mut rd = match tokio::fs::read_dir(&dir).await {
                Ok(r) => r,
                Err(e) => {
                    errors.push(format!("{}: {e}", dir.display()));
                    continue;
                }
            };

            while let Ok(Some(entry)) = rd.next_entry().await {
                let entry_path = entry.path();
                let canon_entry = match tokio::fs::canonicalize(&entry_path).await {
                    Ok(c) => c,
                    Err(e) => {
                        errors.push(format!("{}: {e}", entry_path.display()));
                        continue;
                    }
                };

                // Canonicalized path safety: reject symlinks escaping outside canon_root
                if !canon_entry.starts_with(&canon_root) {
                    errors.push(format!(
                        "skipped path outside library root: {}",
                        entry_path.display()
                    ));
                    continue;
                }

                let rel = canon_entry.strip_prefix(&canon_root).unwrap_or(&canon_entry);
                if is_excluded(exclusions, rel, &canon_entry) {
                    continue;
                }

                let md = match tokio::fs::metadata(&canon_entry).await {
                    Ok(m) => m,
                    Err(e) => {
                        errors.push(format!("{}: {e}", canon_entry.display()));
                        continue;
                    }
                };

                if md.is_dir() {
                    stack.push(canon_entry);
                } else if md.is_file() {
                    let Some((asset_type, mime_type)) = classify_media_file(&canon_entry) else {
                        continue;
                    };
                    let modified_at: DateTime<Utc> = md
                        .modified()
                        .map(DateTime::<Utc>::from)
                        .unwrap_or_else(|_| Utc::now());
                    let created_at: DateTime<Utc> = md
                        .created()
                        .map(DateTime::<Utc>::from)
                        .unwrap_or(modified_at);
                    let file_name = canon_entry
                        .file_name()
                        .map(|s| s.to_string_lossy().into_owned())
                        .unwrap_or_default();

                    files.push(DiscoveredFile {
                        canonical_path: canon_entry.to_string_lossy().into_owned(),
                        relative_path: rel.to_string_lossy().into_owned(),
                        disk_path: canon_entry,
                        file_name,
                        size: md.len() as i64,
                        created_at,
                        modified_at,
                        asset_type,
                        mime_type,
                    });
                }
            }
        }
    }

    Ok(WalkResult { files, errors })
}

pub fn compile_glob_set(patterns: &[String]) -> ApiResult<GlobSet> {
    let mut builder = GlobSetBuilder::new();
    for pat in patterns {
        let trimmed = pat.trim();
        if trimmed.is_empty() {
            continue;
        }
        let glob = Glob::new(trimmed)
            .map_err(|e| ApiError::BadRequest(format!("invalid exclusion glob '{trimmed}': {e}")))?;
        builder.add(glob);
    }
    builder
        .build()
        .map_err(|e| ApiError::BadRequest(format!("failed to compile exclusion globs: {e}")))
}

fn is_excluded(globs: &GlobSet, rel_path: &Path, full_path: &Path) -> bool {
    if globs.is_empty() {
        return false;
    }
    if globs.is_match(rel_path) || globs.is_match(full_path) {
        return true;
    }
    if let Some(name) = rel_path.file_name()
        && globs.is_match(name)
    {
        return true;
    }
    false
}

fn classify_media_file(path: &Path) -> Option<(AssetType, Option<String>)> {
    let ext = path.extension()?.to_string_lossy().to_ascii_lowercase();
    let mime = mime_guess::from_ext(&ext).first().map(|m| m.to_string());

    let asset_type = match ext.as_str() {
        "jpg" | "jpeg" | "png" | "webp" | "heic" | "heif" | "hif" | "avif" | "gif" | "bmp"
        | "tif" | "tiff" | "dng" | "cr2" | "cr3" | "nef" | "arw" | "orf" | "rw2" | "raf"
        | "pef" | "srw" => AssetType::Image,
        "mp4" | "mov" | "m4v" | "mkv" | "webm" | "avi" | "3gp" | "mts" | "m2ts" | "wmv" => {
            AssetType::Video
        }
        "mp3" | "flac" | "wav" | "ogg" | "m4a" | "aac" => AssetType::Audio,
        _ => return None,
    };

    Some((asset_type, mime))
}

async fn hash_file_streaming(path: &Path) -> ApiResult<(Vec<u8>, Vec<u8>)> {
    let mut file = tokio::fs::File::open(path)
        .await
        .map_err(|e| ApiError::Internal(format!("open {}: {e}", path.display())))?;
    let mut sha1 = Sha1::new();
    let mut sha256 = Sha256::new();
    let mut buf = vec![0u8; 64 * 1024];

    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|e| ApiError::Internal(format!("read {}: {e}", path.display())))?;
        if n == 0 {
            break;
        }
        sha1.update(&buf[..n]);
        sha256.update(&buf[..n]);
    }
    Ok((sha1.finalize().to_vec(), sha256.finalize().to_vec()))
}

fn sanitize_relative_storage_key(library_id: LibraryId, rel_path: &str) -> String {
    let cleaned_parts: Vec<String> = rel_path
        .replace('\\', "/")
        .split('/')
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .map(|s| s.to_string())
        .collect();
    if cleaned_parts.is_empty() {
        format!("library/{library_id}/asset")
    } else {
        format!("library/{library_id}/{}", cleaned_parts.join("/"))
    }
}

fn row_to_library_dto(r: &sqlx::postgres::PgRow, asset_count: i64) -> LibraryResponseDto {
    LibraryResponseDto {
        id: LibraryId::from_uuid(r.get("id")),
        owner_id: UserId::from_uuid(r.get("owner_id")),
        name: r.get("name"),
        import_paths: r.get("import_paths"),
        exclusion_patterns: r.get("exclusion_patterns"),
        is_read_only: r.get("is_read_only"),
        watch_enabled: r.get("watch_enabled"),
        asset_count,
        refreshed_at: r.get("refreshed_at"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}
