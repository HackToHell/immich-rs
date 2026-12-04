use immich_ai::{
    AiModelRegistryService, AiTaskStatus, DuplicateDetectionOptions, DuplicateDetectionService,
    EmbeddingAndHybridSearchService, EmbeddingModality, FaceClusteringService,
    OcrAndCaptionService, SmartMemoryGenerator, SmartMemoryOptions,
};
use immich_api_core::AppState;
use immich_assets::{AutoStackEngine, LibraryService, TrashService};
use immich_core::{
    AiModelId, ApiError, ApiResult, AssetFileType, AssetId, AssetType, ClusterGroupId, Job,
    JobName, QueueName, StorageKey, UserId, DEFAULT_CLIP_SPACE_ID, DEFAULT_FACE_SPACE_ID,
};
use immich_db::{try_advisory_xact_lock, prune_changelog, LeasedJob, LockNamespace, JOB_NOTIFY_CHANNEL};
use immich_geo::ReverseGeocoderV2;
use immich_media::{
    compute_dhash64, compute_thumbhash, decode_and_orient, encode_image, extract_motion_photo_mp4,
    pair_live_photo_by_cid, persist_asset_exif, resize_to_max_dim, CompositeMetadataExtractor,
    MetadataExtractor, OutputImageFormat, ResizeAlgorithm,
};
use immich_sharing::{GrantService, SmartAlbumService};
use immich_storage::{IntegrityScanner, ResumableUploadService, StorageTemplateMigrator};
use immich_sync::DatabaseBackupService;
use immich_workflow::{
    CronScheduler, EmailDispatcher, ExtismPluginRuntime, NotificationService, WorkflowEngine,
};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::postgres::PgListener;
use sqlx::Row;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

/// Background worker pool dispatching PostgreSQL `job_queue` leases across all 19 Immich queues.
#[derive(Clone)]
pub struct WorkerPool {
    state: AppState,
    worker_id: String,
    lease_ttl: Duration,
}

impl WorkerPool {
    pub fn new(state: AppState, worker_id: impl Into<String>) -> Self {
        Self {
            state,
            worker_id: worker_id.into(),
            lease_ttl: Duration::from_secs(120),
        }
    }

    /// Process up to `limit` waiting jobs across all queues once (deterministic helper for tests & cron).
    pub async fn process_once(&self, limit_per_queue: i64) -> ApiResult<usize> {
        let _ = self.state.jobs.promote_delayed().await;
        let _ = self.state.jobs.reap_expired_leases().await;

        let mut processed = 0usize;
        for &queue in QueueName::all() {
            // Lease 1 job at a time per iteration so long jobs never expire while waiting in an in-memory batch
            for _ in 0..limit_per_queue.max(1) {
                let leased = self
                    .state
                    .jobs
                    .lease(queue, &self.worker_id, 1, self.lease_ttl)
                    .await?;
                if leased.is_empty() {
                    break;
                }
                for job in leased {
                    self.run_leased_job(job).await;
                    processed += 1;
                }
            }
        }
        Ok(processed)
    }

    /// Continuous worker loop using dedicated `PgListener` on `immich_job_queue` + polling fallback.
    pub async fn run(self, cancel: CancellationToken) {
        info!(worker_id = %self.worker_id, "immich-rs background worker pool started");

        let mut listener = match PgListener::connect_with(self.state.db.pool()).await {
            Ok(mut l) => {
                if let Err(e) = l.listen(JOB_NOTIFY_CHANNEL).await {
                    warn!(error = %e, "failed to LISTEN on job channel; using polling fallback");
                    None
                } else {
                    Some(l)
                }
            }
            Err(e) => {
                warn!(error = %e, "failed to open PgListener; using polling fallback");
                None
            }
        };

        let mut poll_interval = tokio::time::interval(Duration::from_secs(2));
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!(worker_id = %self.worker_id, "worker pool shutting down gracefully");
                    break;
                }
                _ = poll_interval.tick() => {
                    if let Err(e) = self.process_once(4).await {
                        error!(error = %e, "worker poll cycle failed");
                    }
                }
                notif = async {
                    match listener.as_mut() {
                        Some(l) => l.recv().await.ok(),
                        None => std::future::pending().await,
                    }
                } => {
                    if notif.is_some()
                        && let Err(e) = self.process_once(4).await
                    {
                        error!(error = %e, "worker notify dispatch failed");
                    }
                }
            }
        }
    }

    /// Periodic CronScheduler loop electing one cluster leader via PostgreSQL advisory lock.
    pub async fn run_cron(self, cancel: CancellationToken) {
        let sys_cfg = self.state.config.system().await;
        let Ok(mut scheduler) = CronScheduler::from_system_config(&sys_cfg, self.state.now()) else {
            warn!("failed to initialize CronScheduler from system config");
            return;
        };

        let mut tick = tokio::time::interval(Duration::from_secs(60));
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!("cron scheduler shutting down");
                    break;
                }
                _ = tick.tick() => {
                    if let Ok(mut tx) = self.state.db.begin().await
                        && try_advisory_xact_lock(&mut tx, LockNamespace::MemoryCreation, 77701).await.unwrap_or(false)
                    {
                        let _ = scheduler.tick(self.state.now(), &self.state.jobs, &self.state.db).await;
                        let _ = tx.commit().await;
                    }
                }
            }
        }
    }

    async fn run_leased_job(&self, leased: LeasedJob) {
        let parsed: Result<Job, _> = serde_json::from_value(leased.payload.clone());
        match parsed {
            Ok(job) => {
                // Spawn periodic lease heartbeat every TTL/3 so long jobs never get reaped while running
                let hb_jobs = self.state.jobs.clone();
                let hb_id = leased.id;
                let hb_token = leased.lease_token;
                let hb_ttl = self.lease_ttl;
                let hb_cancel = CancellationToken::new();
                let hb_cancel_child = hb_cancel.clone();
                let hb_handle = tokio::spawn(async move {
                    let mut interval = tokio::time::interval(hb_ttl / 3);
                    interval.tick().await;
                    loop {
                        tokio::select! {
                            _ = hb_cancel_child.cancelled() => break,
                            _ = interval.tick() => {
                                match hb_jobs.heartbeat(hb_id, hb_token, hb_ttl).await {
                                    Ok(true) => {}
                                    _ => break,
                                }
                            }
                        }
                    }
                });

                let res = self.execute_job(job).await;
                hb_cancel.cancel();
                let _ = hb_handle.await;

                match res {
                    Ok(()) => {
                        let _ = self.state.jobs.complete(leased.id, leased.lease_token).await;
                    }
                    Err(err) => {
                        let retryable = !matches!(err, ApiError::BadRequest(_) | ApiError::NotFound(_));
                        warn!(job_id = %leased.id, job_name = %leased.job_name, error = %err, "job failed");
                        let _ = self
                            .state
                            .jobs
                            .fail(leased.id, leased.lease_token, &err.to_string(), retryable)
                            .await;
                    }
                }
            }
            Err(e) => {
                let _ = self
                    .state
                    .jobs
                    .fail(
                        leased.id,
                        leased.lease_token,
                        &format!("invalid job payload: {e}"),
                        false,
                    )
                    .await;
            }
        }
    }

    async fn execute_job(&self, job: Job) -> ApiResult<()> {
        match job {
            Job::GenerateThumbnails { asset_id, .. } => self.handle_thumbnails(asset_id).await,
            Job::ExtractMetadata { asset_id, .. } => self.handle_metadata(asset_id).await,
            Job::SmartSearchEmbed {
                asset_id, space_id, ..
            } => self.handle_embed(asset_id, space_id).await,
            Job::DetectFaces { asset_id, .. } => self.handle_detect_faces(asset_id).await,
            Job::RecognizeFaces {
                cluster_group_id, ..
            } => self.handle_recognize_faces(cluster_group_id).await,
            Job::OcrExtract { asset_id, .. } => self.handle_ocr(asset_id).await,
            Job::VlmCaption { asset_id, .. } => self.handle_vlm_caption(asset_id).await,
            Job::DetectDuplicates { owner_id } => {
                let cfg = self.state.config.system().await;
                let dups = DuplicateDetectionService::new(self.state.db.clone());
                let opts = DuplicateDetectionOptions {
                    max_clip_distance: Some(cfg.machine_learning.duplicate_detection_max_distance),
                    ..Default::default()
                };
                let _ = dups.detect_duplicates(owner_id, opts).await?;
                Ok(())
            }
            Job::AutoStackRun { owner_id } => {
                let engine = AutoStackEngine::new(self.state.db.clone());
                let _ = engine.run_auto_stack(owner_id).await?;
                Ok(())
            }
            Job::SmartAlbumEvaluate { smart_album_id } => {
                let svc = SmartAlbumService::new(self.state.db.clone());
                let _ = svc.materialize_smart_album(smart_album_id).await?;
                Ok(())
            }
            Job::SmartMemoryGenerate { owner_id } => {
                let mem_gen = SmartMemoryGenerator::new(self.state.db.clone());
                let _ = mem_gen
                    .generate_for_owner(owner_id, self.state.now(), &SmartMemoryOptions::default())
                    .await?;
                Ok(())
            }
            Job::WorkflowAssetTrigger {
                asset_id,
                owner_id,
                trigger,
            } => {
                let timeouts = self.state.config.app.timeouts.clone();
                let engine = WorkflowEngine::new(
                    self.state.db.clone(),
                    self.state.access.clone(),
                    self.state.jobs.clone(),
                    NotificationService::new(self.state.db.clone()),
                    ExtismPluginRuntime::new(self.state.db.clone(), timeouts.clone()),
                    self.state.clock.clone(),
                    timeouts,
                );
                let _ = engine
                    .dispatch_asset_trigger(owner_id, &trigger, asset_id)
                    .await?;
                Ok(())
            }
            Job::StorageTemplateMigrationSingle { asset_id } => {
                let mig = StorageTemplateMigrator::new(
                    self.state.db.clone(),
                    self.state.storage.clone(),
                    self.state.config.clone(),
                );
                let _ = mig.migrate_asset(asset_id).await?;
                Ok(())
            }
            Job::LibraryScan { library_id, force } => {
                let svc = LibraryService::new(
                    self.state.db.clone(),
                    self.state.jobs.clone(),
                    self.state.clock.clone(),
                    &self.state.config.app.timeouts,
                );
                let owner_row: Option<(Uuid, Uuid)> = sqlx::query_as(
                    "SELECT l.owner_id, u.cluster_group_id FROM libraries l JOIN users u ON u.id = l.owner_id WHERE l.id = $1",
                )
                .bind(library_id.into_inner())
                .fetch_optional(self.state.db.pool())
                .await?;
                if let Some((owner_id, cg_id)) = owner_row {
                    let principal = immich_core::Principal::service_for_user(
                        UserId::from_uuid(owner_id),
                        ClusterGroupId::from_uuid(cg_id),
                    );
                    let _ = svc
                        .scan_library(&principal, library_id, force, self.state.ingest.as_ref())
                        .await?;
                }
                Ok(())
            }
            Job::GrantExpirySweep => {
                let grants = GrantService::new(self.state.db.clone());
                let _ = grants.sweep_expired_grants().await?;
                Ok(())
            }
            Job::UploadSessionCleanup => {
                let uploads = ResumableUploadService::new(
                    self.state.db.clone(),
                    self.state.storage.clone(),
                    self.state.jobs.clone(),
                    self.state.clock.clone(),
                    self.state.config.clone(),
                );
                let _ = uploads.cleanup_expired_uploads(None).await?;
                Ok(())
            }
            Job::DatabaseBackup => {
                let cfg = self.state.config.system().await;
                let backup_dir = self.state.config.app.media_location.join("backups");
                let svc = DatabaseBackupService::new(
                    self.state.db.clone(),
                    backup_dir,
                    self.state.config.app.database_url.clone(),
                );
                let _ = svc.create_backup(cfg.backup.keep_last_amount).await?;
                Ok(())
            }
            Job::IntegrityCheck { report_type } => {
                let scanner =
                    IntegrityScanner::new(self.state.db.clone(), self.state.storage.clone());
                let verify = report_type == "checksum_mismatch";
                let _ = scanner.scan(verify).await?;
                Ok(())
            }
            Job::AssetDelete { asset_id, .. } => {
                let files: Vec<String> = sqlx::query_scalar(
                    "SELECT path FROM asset_files WHERE asset_id = $1",
                )
                .bind(asset_id.into_inner())
                .fetch_all(self.state.db.pool())
                .await?;
                for p in files {
                    if let Ok(key) = StorageKey::parse(&p) {
                        let _ = self.state.storage.delete(&key).await;
                    }
                }
                let orig: Option<(String, bool)> = sqlx::query_as(
                    "DELETE FROM assets WHERE id = $1 RETURNING original_path, is_external",
                )
                .bind(asset_id.into_inner())
                .fetch_optional(self.state.db.pool())
                .await?;
                if let Some((path, false)) = orig
                    && let Ok(key) = StorageKey::parse(&path)
                {
                    let _ = self.state.storage.delete(&key).await;
                }
                Ok(())
            }
            Job::SendNotificationEmail {
                user_id,
                subject,
                body_html,
            } => {
                let email: Option<String> =
                    sqlx::query_scalar("SELECT email FROM users WHERE id = $1")
                        .bind(user_id.into_inner())
                        .fetch_optional(self.state.db.pool())
                        .await?;
                if let Some(addr) = email {
                    let cfg = self.state.config.system().await;
                    let dispatcher = EmailDispatcher::new(
                        cfg.notifications,
                        self.state.config.app.timeouts.clone(),
                    );
                    dispatcher.send_raw(&addr, &subject, &body_html, None).await?;
                }
                Ok(())
            }
            Job::Custom { job_name, .. } => self.handle_custom_job(job_name).await,
            Job::EncodeVideo { .. } => Ok(()),
        }
    }

    async fn handle_custom_job(&self, job_name: JobName) -> ApiResult<()> {
        match job_name {
            JobName::AuditTableCleanup => {
                let _ = prune_changelog(&self.state.db, 31).await?;
                Ok(())
            }
            JobName::AssetEmptyTrash => {
                let cfg = self.state.config.system().await;
                if cfg.trash.enabled {
                    let trash = TrashService::new(
                        self.state.db.clone(),
                        self.state.events.clone(),
                        self.state.clock.clone(),
                    );
                    let res = trash.purge_expired_trash(cfg.trash.days).await?;
                    for key_str in res.storage_keys_to_purge {
                        if let Ok(key) = StorageKey::parse(&key_str) {
                            let _ = self.state.storage.delete(&key).await;
                        }
                    }
                }
                Ok(())
            }
            JobName::PersonCleanup => {
                sqlx::query(
                    "DELETE FROM person_groups pg
                      WHERE NOT EXISTS (
                          SELECT 1 FROM asset_faces af
                           WHERE af.person_group_id = pg.id AND af.deleted_at IS NULL
                      )
                        AND NOT EXISTS (
                          SELECT 1 FROM person_profiles pp
                           WHERE pp.person_group_id = pg.id AND pp.name <> ''
                      )",
                )
                .execute(self.state.db.pool())
                .await?;
                Ok(())
            }
            JobName::MemoryGenerate => {
                let user_ids: Vec<Uuid> =
                    sqlx::query_scalar("SELECT id FROM users WHERE status = 'active' AND deleted_at IS NULL")
                        .fetch_all(self.state.db.pool())
                        .await?;
                let mem_gen = SmartMemoryGenerator::new(self.state.db.clone());
                let now = self.state.now();
                for uid in user_ids {
                    let _ = mem_gen
                        .generate_for_owner(UserId::from_uuid(uid), now, &SmartMemoryOptions::default())
                        .await;
                }
                Ok(())
            }
            JobName::IntegrityMissingFiles
            | JobName::IntegrityUntrackedFiles
            | JobName::IntegrityChecksumFiles
            | JobName::IntegrityMissingFilesRefresh
            | JobName::IntegrityUntrackedRefresh
            | JobName::IntegrityChecksumFilesRefresh => {
                let scanner =
                    IntegrityScanner::new(self.state.db.clone(), self.state.storage.clone());
                let verify = matches!(
                    job_name,
                    JobName::IntegrityChecksumFiles | JobName::IntegrityChecksumFilesRefresh
                );
                let _ = scanner.scan(verify).await?;
                Ok(())
            }
            JobName::IntegrityDeleteReports | JobName::IntegrityDeleteReportType => {
                sqlx::query("DELETE FROM integrity_reports")
                    .execute(self.state.db.pool())
                    .await?;
                Ok(())
            }
            _ => Ok(()),
        }
    }

    async fn load_asset_header(
        &self,
        asset_id: AssetId,
    ) -> ApiResult<Option<(UserId, String, String, bool)>> {
        let row = sqlx::query(
            "SELECT owner_id, original_path, type, is_external FROM assets WHERE id = $1 AND status = 'active'",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.state.db.pool())
        .await?;

        Ok(row.map(|r| {
            (
                UserId::from_uuid(r.get("owner_id")),
                r.get("original_path"),
                r.get("type"),
                r.get("is_external"),
            )
        }))
    }

    async fn read_asset_bytes(&self, path: &str, is_external: bool) -> ApiResult<bytes::Bytes> {
        if is_external {
            let p = std::path::PathBuf::from(path);
            let data = tokio::time::timeout(
                self.state.config.app.timeouts.storage_op(),
                tokio::fs::read(&p),
            )
            .await
            .map_err(|_| ApiError::Timeout("reading external asset timed out".into()))?
            .map_err(|e| ApiError::NotFound(format!("external asset unreadable ({path}): {e}")))?;
            Ok(bytes::Bytes::from(data))
        } else {
            let key = StorageKey::parse(path)?;
            self.state.storage.get_bytes(&key).await
        }
    }

    /// Load EXIF-oriented JPEG bytes for ML inference (reuses preview thumbnail if available,
    /// otherwise decodes + applies EXIF orientation in `spawn_blocking` so rotated portraits detect faces!).
    async fn load_oriented_ml_image(
        &self,
        asset_id: AssetId,
        original_path: &str,
        is_external: bool,
    ) -> ApiResult<bytes::Bytes> {
        if let Some(preview_path) = sqlx::query_scalar::<_, String>(
            "SELECT path FROM asset_files WHERE asset_id = $1 AND type = 'preview' AND is_edited = false LIMIT 1",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.state.db.pool())
        .await?
            && let Ok(key) = StorageKey::parse(&preview_path)
            && let Ok(bytes) = self.state.storage.get_bytes(&key).await
        {
            return Ok(bytes);
        }

        let raw = self.read_asset_bytes(original_path, is_external).await?;
        let oriented = tokio::task::spawn_blocking(move || -> ApiResult<bytes::Bytes> {
            let decoded = decode_and_orient(&raw, None)?;
            let resized = resize_to_max_dim(&decoded.image, 1440, ResizeAlgorithm::Lanczos3)?;
            encode_image(&resized, OutputImageFormat::Jpeg { quality: 90 })
        })
        .await
        .map_err(|e| ApiError::Internal(format!("ml image orient task panicked: {e}")))??;

        Ok(oriented)
    }

    async fn handle_thumbnails(&self, asset_id: AssetId) -> ApiResult<()> {
        let Some((_owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type != "IMAGE" {
            return Ok(());
        }
        let data = self.read_asset_bytes(&path, is_external).await?;

        let (width, height, th, phash, thumb_bytes, preview_bytes) =
            tokio::task::spawn_blocking(move || -> ApiResult<_> {
                let decoded = decode_and_orient(&data, None)?;
                let width = decoded.width as i32;
                let height = decoded.height as i32;
                let th = compute_thumbhash(&decoded.image)?;
                let phash = compute_dhash64(&decoded.image)?;
                let thumb_img = resize_to_max_dim(&decoded.image, 250, ResizeAlgorithm::CatmullRom)?;
                let preview_img = resize_to_max_dim(&decoded.image, 1440, ResizeAlgorithm::Lanczos3)?;
                let thumb_bytes = encode_image(&thumb_img, OutputImageFormat::Webp)?;
                let preview_bytes =
                    encode_image(&preview_img, OutputImageFormat::Jpeg { quality: 85 })?;
                Ok((width, height, th, phash, thumb_bytes, preview_bytes))
            })
            .await
            .map_err(|e| ApiError::Internal(format!("thumbnail generation panicked: {e}")))??;

        let thumb_key = StorageKey::parse(&format!("thumbs/{asset_id}_thumb.webp"))?;
        let preview_key = StorageKey::parse(&format!("thumbs/{asset_id}_preview.jpg"))?;
        self.state
            .storage
            .put_bytes(&thumb_key, thumb_bytes.clone())
            .await?;
        self.state
            .storage
            .put_bytes(&preview_key, preview_bytes.clone())
            .await?;

        let mut tx = self.state.db.begin().await?;
        sqlx::query(
            "UPDATE assets SET width = $2, height = $3, thumbhash = $4, phash = $5 WHERE id = $1",
        )
        .bind(asset_id.into_inner())
        .bind(width)
        .bind(height)
        .bind(&th)
        .bind(phash)
        .execute(tx.as_conn())
        .await?;

        for (ft, key, sz) in [
            (AssetFileType::Thumbnail, &thumb_key, thumb_bytes.len() as i64),
            (AssetFileType::Preview, &preview_key, preview_bytes.len() as i64),
        ] {
            sqlx::query(
                "INSERT INTO asset_files (asset_id, type, path, is_edited, file_size_in_bytes)
                 VALUES ($1, $2, $3, false, $4)
                 ON CONFLICT (asset_id, type, is_edited)
                 DO UPDATE SET path = EXCLUDED.path, file_size_in_bytes = EXCLUDED.file_size_in_bytes",
            )
            .bind(asset_id.into_inner())
            .bind(ft.as_str())
            .bind(key.as_str())
            .bind(sz)
            .execute(tx.as_conn())
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    async fn handle_metadata(&self, asset_id: AssetId) -> ApiResult<()> {
        let Some((owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type == "IMAGE" {
            let data = self.read_asset_bytes(&path, is_external).await?;
            let extractor = CompositeMetadataExtractor::new(
                self.state.config.app.timeouts.clone(),
                false,
            );
            if let Ok(meta) = extractor.extract(None, Some(&data)).await {
                let lat = meta.latitude;
                let lon = meta.longitude;
                let live_cid = meta.live_photo_cid.clone();
                let _ = persist_asset_exif(&self.state.db, asset_id, &meta, Some(data.len() as i64)).await;
                if let (Some(lat), Some(lon)) = (lat, lon) {
                    let geocoder = ReverseGeocoderV2::new(self.state.db.clone());
                    let _ = geocoder
                        .resolve_and_persist_asset_location(asset_id, lat, lon)
                        .await;
                }
                if let Some(ref cid) = live_cid {
                    let _ = pair_live_photo_by_cid(
                        &self.state.db,
                        owner_id,
                        asset_id,
                        AssetType::Image,
                        cid,
                    )
                    .await;
                }
            }

            // Extract embedded Android Motion Photo MP4 companion video if present and not yet linked
            let already_linked: bool = sqlx::query_scalar(
                "SELECT live_photo_video_id IS NOT NULL FROM assets WHERE id = $1",
            )
            .bind(asset_id.into_inner())
            .fetch_optional(self.state.db.pool())
            .await?
            .unwrap_or(true);

            if !already_linked
                && let Ok(Some(extracted)) = extract_motion_photo_mp4(&data)
                && !extracted.mp4_bytes.is_empty()
            {
                let vid_id = AssetId::new();
                let vid_key = StorageKey::parse(&format!("upload/{owner_id}/motion_{vid_id}.mp4"))?;
                if self
                    .state
                    .storage
                    .put_bytes(&vid_key, extracted.mp4_bytes.clone())
                    .await
                    .is_ok()
                {
                    let mut sha1_h = Sha1::new();
                    sha1_h.update(&extracted.mp4_bytes);
                    let sha1_sum = sha1_h.finalize().to_vec();
                    let mut sha256_h = Sha256::new();
                    sha256_h.update(&extracted.mp4_bytes);
                    let sha256_sum = sha256_h.finalize().to_vec();

                    let mut tx = self.state.db.begin().await?;
                    let inserted: Option<Uuid> = sqlx::query_scalar(
                        "INSERT INTO assets (
                            id, owner_id, type, status, visibility, original_path, original_file_name,
                            checksum_sha1, checksum_sha256, file_size_in_bytes
                         ) VALUES ($1, $2, 'VIDEO', 'active', 'hidden', $3, $4, $5, $6, $7)
                         ON CONFLICT DO NOTHING
                         RETURNING id",
                    )
                    .bind(vid_id.into_inner())
                    .bind(owner_id.into_inner())
                    .bind(vid_key.as_str())
                    .bind(format!("motion_{asset_id}.mp4"))
                    .bind(&sha1_sum)
                    .bind(&sha256_sum)
                    .bind(extracted.mp4_bytes.len() as i64)
                    .fetch_optional(tx.as_conn())
                    .await?;

                    if let Some(vuuid) = inserted {
                        sqlx::query("INSERT INTO asset_exif (asset_id, file_size_in_bytes) VALUES ($1, $2) ON CONFLICT DO NOTHING")
                            .bind(vuuid)
                            .bind(extracted.mp4_bytes.len() as i64)
                            .execute(tx.as_conn())
                            .await?;
                        sqlx::query("UPDATE assets SET live_photo_video_id = $2 WHERE id = $1")
                            .bind(asset_id.into_inner())
                            .bind(vuuid)
                            .execute(tx.as_conn())
                            .await?;
                    }
                    tx.commit().await?;
                }
            }
        } else if asset_type == "VIDEO" {
            let data = self.read_asset_bytes(&path, is_external).await?;
            let tmp = std::env::temp_dir().join(format!("immich-probe-{asset_id}.mp4"));
            if tokio::fs::write(&tmp, &data).await.is_ok() {
                if let Ok(probe) = immich_media::probe_video(&tmp, &self.state.config.app.timeouts).await {
                    let _ = immich_media::persist_video_probe(&self.state.db, asset_id, &probe, None).await;
                }
                let _ = tokio::fs::remove_file(&tmp).await;
            }
        }
        Ok(())
    }

    async fn handle_embed(
        &self,
        asset_id: AssetId,
        space_id: Option<immich_core::EmbeddingSpaceId>,
    ) -> ApiResult<()> {
        let Some((_owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type != "IMAGE" {
            return Ok(());
        }
        let data = self
            .load_oriented_ml_image(asset_id, &path, is_external)
            .await?;
        let target_space = space_id.unwrap_or(DEFAULT_CLIP_SPACE_ID);
        let vec = self.state.ml.encode_image(target_space, data).await?;
        let reg = AiModelRegistryService::new(self.state.db.clone());
        let models = reg.list_ai_models(Some("clip_visual")).await?;
        let model_id = models
            .first()
            .map(|m| m.id)
            .unwrap_or_else(|| AiModelId::from_uuid(Uuid::parse_str("01900000-0000-7000-8000-000000000101").unwrap()));
        let svc = EmbeddingAndHybridSearchService::new(self.state.db.clone(), self.state.ml.clone());
        svc.store_asset_embedding(
            asset_id,
            target_space,
            model_id,
            EmbeddingModality::Image,
            0,
            &vec,
        )
        .await?;
        let _ = reg
            .track_asset_ai_state(asset_id, "clip_visual", model_id, AiTaskStatus::Completed, None)
            .await;
        Ok(())
    }

    async fn handle_detect_faces(&self, asset_id: AssetId) -> ApiResult<()> {
        let Some((_owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type != "IMAGE" {
            return Ok(());
        }
        let data = self
            .load_oriented_ml_image(asset_id, &path, is_external)
            .await?;
        let cfg = self.state.config.system().await;
        let detected = self
            .state
            .ml
            .detect_faces(data, cfg.machine_learning.facial_recognition_min_score)
            .await?;
        let reg = AiModelRegistryService::new(self.state.db.clone());
        let models = reg.list_ai_models(Some("face_embed")).await?;
        let model_id = models
            .first()
            .map(|m| m.id)
            .unwrap_or_else(|| AiModelId::from_uuid(Uuid::parse_str("01900000-0000-7000-8000-000000000104").unwrap()));
        if !detected.is_empty() {
            let face_svc = FaceClusteringService::new(self.state.db.clone());
            let _ = face_svc
                .store_detected_faces(asset_id, DEFAULT_FACE_SPACE_ID, model_id, &detected)
                .await?;

            if let Some(cg_id) = sqlx::query_scalar::<_, Uuid>(
                "SELECT u.cluster_group_id FROM assets a JOIN users u ON u.id = a.owner_id WHERE a.id = $1",
            )
            .bind(asset_id.into_inner())
            .fetch_optional(self.state.db.pool())
            .await?
            {
                let _ = self
                    .state
                    .jobs
                    .enqueue_now(
                        &Job::RecognizeFaces {
                            cluster_group_id: ClusterGroupId::from_uuid(cg_id),
                            deferred: false,
                        },
                        0,
                        None,
                    )
                    .await;
            }
        }
        let _ = reg
            .track_asset_ai_state(asset_id, "face_detect", model_id, AiTaskStatus::Completed, None)
            .await;
        Ok(())
    }

    async fn handle_recognize_faces(&self, cluster_group_id: ClusterGroupId) -> ApiResult<()> {
        let cfg = self.state.config.system().await;
        let faces = FaceClusteringService::new(self.state.db.clone());
        let _ = faces
            .cluster_group_faces(
                cluster_group_id,
                DEFAULT_FACE_SPACE_ID,
                cfg.machine_learning.facial_recognition_max_distance,
                cfg.machine_learning.facial_recognition_min_faces,
            )
            .await?;

        // Generate cropped face thumbnails for any person_profiles in this cluster group missing one
        let missing = sqlx::query(
            "SELECT DISTINCT ON (pp.person_group_id)
                    pp.person_group_id, af.id AS face_id, af.asset_id,
                    af.bounding_box_x1, af.bounding_box_y1, af.bounding_box_x2, af.bounding_box_y2,
                    af.image_width, af.image_height, a.original_path, a.is_external
               FROM person_profiles pp
               JOIN asset_faces af ON af.id = pp.face_asset_id
               JOIN assets a ON a.id = af.asset_id
              WHERE pp.cluster_group_id = $1
                AND (pp.thumbnail_path = '' OR pp.thumbnail_path IS NULL)
                AND af.deleted_at IS NULL
                AND a.visibility <> 'locked'
                AND a.status = 'active'",
        )
        .bind(cluster_group_id.into_inner())
        .fetch_all(self.state.db.pool())
        .await?;

        for row in missing {
            let pg_id: Uuid = row.get("person_group_id");
            let aid = AssetId::from_uuid(row.get("asset_id"));
            let orig_path: String = row.get("original_path");
            let is_ext: bool = row.get("is_external");
            let x1: i32 = row.get("bounding_box_x1");
            let y1: i32 = row.get("bounding_box_y1");
            let x2: i32 = row.get("bounding_box_x2");
            let y2: i32 = row.get("bounding_box_y2");
            let fw: i32 = row.get("image_width");
            let fh: i32 = row.get("image_height");

            let Ok(img_bytes) = self.load_oriented_ml_image(aid, &orig_path, is_ext).await else {
                continue;
            };
            let cropped = tokio::task::spawn_blocking(move || -> ApiResult<bytes::Bytes> {
                let decoded = decode_and_orient(&img_bytes, None)?;
                let img = decoded.image;
                let iw = img.width() as f64;
                let ih = img.height() as f64;
                let sx = if fw > 0 { iw / (fw as f64) } else { 1.0 };
                let sy = if fh > 0 { ih / (fh as f64) } else { 1.0 };
                let bw = ((x2 - x1).max(16) as f64) * sx;
                let bh = ((y2 - y1).max(16) as f64) * sy;
                let pad_x = bw * 0.25;
                let pad_y = bh * 0.25;
                let cx = ((x1 as f64) * sx - pad_x).max(0.0) as u32;
                let cy = ((y1 as f64) * sy - pad_y).max(0.0) as u32;
                let cw = ((bw + 2.0 * pad_x).min(iw - cx as f64).max(16.0)) as u32;
                let ch = ((bh + 2.0 * pad_y).min(ih - cy as f64).max(16.0)) as u32;
                let crop = img.crop_imm(cx, cy, cw, ch);
                let thumb = resize_to_max_dim(&crop, 250, ResizeAlgorithm::Lanczos3)?;
                encode_image(&thumb, OutputImageFormat::Jpeg { quality: 85 })
            })
            .await
            .ok()
            .and_then(|r| r.ok());

            if let Some(jpeg) = cropped
                && let Ok(key) = StorageKey::parse(&format!("thumbs/faces/{pg_id}.jpg"))
                && self.state.storage.put_bytes(&key, jpeg).await.is_ok()
            {
                let _ = sqlx::query(
                    "UPDATE person_profiles
                        SET thumbnail_path = $2
                      WHERE person_group_id = $1 AND (thumbnail_path = '' OR thumbnail_path IS NULL)",
                )
                .bind(pg_id)
                .bind(key.as_str())
                .execute(self.state.db.pool())
                .await;
            }
        }
        Ok(())
    }

    async fn handle_ocr(&self, asset_id: AssetId) -> ApiResult<()> {
        let Some((_owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type != "IMAGE" {
            return Ok(());
        }
        let data = self
            .load_oriented_ml_image(asset_id, &path, is_external)
            .await?;
        let cfg = self.state.config.system().await;
        let boxes = self
            .state
            .ml
            .extract_ocr(data, cfg.machine_learning.ocr_min_detection_score)
            .await?;
        let ocr_svc = OcrAndCaptionService::new(self.state.db.clone());
        let _ = ocr_svc.save_ocr(asset_id, &boxes).await?;
        let reg = AiModelRegistryService::new(self.state.db.clone());
        let models = reg.list_ai_models(Some("ocr")).await?;
        if let Some(m) = models.first() {
            let _ = reg
                .track_asset_ai_state(asset_id, "ocr", m.id, AiTaskStatus::Completed, None)
                .await;
        }
        Ok(())
    }

    async fn handle_vlm_caption(&self, asset_id: AssetId) -> ApiResult<()> {
        let Some((_owner_id, path, asset_type, is_external)) =
            self.load_asset_header(asset_id).await?
        else {
            return Ok(());
        };
        if asset_type != "IMAGE" {
            return Ok(());
        }
        let data = self
            .load_oriented_ml_image(asset_id, &path, is_external)
            .await?;
        let cap = self.state.ml.generate_caption(data).await?;
        let reg = AiModelRegistryService::new(self.state.db.clone());
        let models = reg.list_ai_models(Some("vlm_caption")).await?;
        let model_id = models
            .first()
            .map(|m| m.id)
            .unwrap_or_else(|| AiModelId::from_uuid(Uuid::parse_str("01900000-0000-7000-8000-000000000106").unwrap()));
        let svc = OcrAndCaptionService::new(self.state.db.clone());
        let _ = svc.save_caption(asset_id, model_id, &cap, None).await?;
        let _ = reg
            .track_asset_ai_state(asset_id, "vlm_caption", model_id, AiTaskStatus::Completed, None)
            .await;
        Ok(())
    }
}
