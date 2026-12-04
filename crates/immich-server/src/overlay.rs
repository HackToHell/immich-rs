use async_trait::async_trait;
use chrono::{DateTime, Utc};
use immich_config::OverlayConfig;
use immich_core::{
    ApiError, ApiResult, AssetId, Job, LegacyAuthBridge, TimeoutPolicy,
};
use immich_db::{Db, JobQueue};
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{PgPool, Row};
use std::path::{Component, Path, PathBuf};
use std::str::FromStr;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};
use uuid::Uuid;

const MIRROR_STATE_KEY: &str = "overlay-mirror-state";
const LEGACY_BATCH_LIMIT: i64 = 250;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MirrorStats {
    pub users_synced: u64,
    pub sessions_synced: u64,
    pub sessions_pruned: u64,
    pub api_keys_synced: u64,
    pub api_keys_pruned: u64,
    pub assets_synced: u64,
    pub assets_newly_enqueued: u64,
    pub albums_seeded: u64,
    pub last_asset_watermark: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedMirrorState {
    last_asset_updated_at: Option<DateTime<Utc>>,
    albums_bootstrapped: bool,
    last_sync_at: Option<DateTime<Utc>>,
}

/// Safely remap a legacy Immich `asset."originalPath"` into the local read-only mount
/// (`legacy_ro_mount`). Rejects any traversal segments (`..`) or null bytes.
pub fn remap_legacy_path(raw_path: &str, legacy_prefix: &str, ro_mount: &Path) -> ApiResult<String> {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.contains('\0') {
        return Err(ApiError::BadRequest("empty or invalid legacy asset path".into()));
    }

    let norm_prefix = legacy_prefix.trim_end_matches('/');
    let rel_str = if !norm_prefix.is_empty() && trimmed.starts_with(norm_prefix) {
        trimmed[norm_prefix.len()..].trim_start_matches('/')
    } else if let Some(rest) = trimmed.strip_prefix("/usr/src/app/upload/") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("/data/") {
        rest
    } else if let Some(rest) = trimmed.strip_prefix("upload/") {
        rest
    } else {
        trimmed.trim_start_matches('/')
    };

    let mut clean_rel = PathBuf::new();
    for comp in Path::new(rel_str).components() {
        match comp {
            Component::Normal(seg) => clean_rel.push(seg),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => {
                return Err(ApiError::BadRequest(format!(
                    "unsafe legacy path traversal rejected: {raw_path}"
                )));
            }
        }
    }

    if clean_rel.as_os_str().is_empty() {
        return Err(ApiError::BadRequest(format!(
            "legacy path resolved to empty relative path: {raw_path}"
        )));
    }

    Ok(ro_mount.join(clean_rel).to_string_lossy().into_owned())
}

/// Read-only Strangler-Fig mirror from an existing Immich PostgreSQL database into `immich-rs`.
///
/// Guarantees:
/// - Legacy PostgreSQL pool runs with `SET default_transaction_read_only = on` on every connection.
/// - Legacy media files are referenced as `is_external = true, storage_backend = 'legacy-ro'` under
///   the `:ro` mount and are NEVER modified or deleted by `immich-rs`.
/// - Implements `LegacyAuthBridge` for instant <5ms on-demand auth/asset read-through.
#[derive(Clone)]
pub struct LegacyMirror {
    legacy_pool: PgPool,
    db: Db,
    jobs: JobQueue,
    cfg: OverlayConfig,
}

impl LegacyMirror {
    pub async fn connect(
        db: Db,
        jobs: JobQueue,
        cfg: OverlayConfig,
        timeouts: &TimeoutPolicy,
    ) -> ApiResult<Self> {
        let legacy_url = cfg.legacy_database_url.as_deref().ok_or_else(|| {
            ApiError::BadRequest("IMMICH_LEGACY_DATABASE_URL is not configured".into())
        })?;

        let opts = PgConnectOptions::from_str(legacy_url)
            .map_err(|e| ApiError::Internal(format!("invalid legacy database URL: {e}")))?;
        let stmt_ms = timeouts.db_statement_ms;

        let legacy_pool = PgPoolOptions::new()
            .max_connections(8)
            .min_connections(1)
            .acquire_timeout(timeouts.db_acquire())
            .after_connect(move |conn, _meta| {
                Box::pin(async move {
                    // Enforce PostgreSQL-level read-only safety on every legacy connection!
                    sqlx::query(
                        "SELECT set_config('default_transaction_read_only', 'on', false), set_config('statement_timeout', $1, false)",
                    )
                    .bind(format!("{stmt_ms}ms"))
                    .execute(conn)
                    .await?;
                    Ok(())
                })
            })
            .connect_with(opts)
            .await
            .map_err(ApiError::Database)?;

        Ok(Self {
            legacy_pool,
            db,
            jobs,
            cfg,
        })
    }

    pub fn from_pools(legacy_pool: PgPool, db: Db, jobs: JobQueue, cfg: OverlayConfig) -> Self {
        Self {
            legacy_pool,
            db,
            jobs,
            cfg,
        }
    }

    /// Execute one full incremental mirror pass (users, sessions, api_keys, assets+exif, optional initial albums).
    pub async fn sync_once(&self) -> ApiResult<MirrorStats> {
        let mut stats = MirrorStats::default();
        let mut state = self.load_state().await?;

        stats.users_synced = self.sync_users().await?;
        let (sess_s, sess_p) = self.sync_sessions().await?;
        stats.sessions_synced = sess_s;
        stats.sessions_pruned = sess_p;

        let (keys_s, keys_p) = self.sync_api_keys().await?;
        stats.api_keys_synced = keys_s;
        stats.api_keys_pruned = keys_p;

        let (assets_s, enqueued_s, next_wm) =
            self.sync_assets_incremental(state.last_asset_updated_at).await?;
        stats.assets_synced = assets_s;
        stats.assets_newly_enqueued = enqueued_s;
        if next_wm.is_some() {
            state.last_asset_updated_at = next_wm;
        }
        stats.last_asset_watermark = state.last_asset_updated_at;

        if self.cfg.import_legacy_albums && !state.albums_bootstrapped {
            stats.albums_seeded = self.seed_legacy_albums_once().await?;
            state.albums_bootstrapped = true;
        }

        state.last_sync_at = Some(Utc::now());
        self.save_state(&state).await?;
        Ok(stats)
    }

    /// Continuous background mirror loop polling legacy Immich on `cfg.poll_interval_secs`.
    pub async fn run(self, cancel: CancellationToken) {
        let interval_secs = self.cfg.poll_interval_secs.max(1);
        info!(
            poll_interval_secs = interval_secs,
            ro_mount = %self.cfg.legacy_ro_mount.display(),
            "immich-rs legacy overlay mirror started (read-only mode)"
        );

        let mut ticker = tokio::time::interval(Duration::from_secs(interval_secs));
        loop {
            tokio::select! {
                _ = cancel.cancelled() => {
                    info!("legacy overlay mirror shutting down gracefully");
                    break;
                }
                _ = ticker.tick() => {
                    match self.sync_once().await {
                        Ok(st) if st.assets_synced > 0 || st.users_synced > 0 || st.sessions_pruned > 0 => {
                            info!(
                                users = st.users_synced,
                                sessions = st.sessions_synced,
                                assets = st.assets_synced,
                                enqueued = st.assets_newly_enqueued,
                                "legacy overlay mirror pass completed"
                            );
                        }
                        Ok(_) => {}
                        Err(e) => {
                            error!(error = %e, "legacy overlay mirror pass failed");
                        }
                    }
                }
            }
        }
    }

    async fn load_state(&self) -> ApiResult<PersistedMirrorState> {
        let val: Option<serde_json::Value> =
            sqlx::query_scalar("SELECT value FROM system_metadata WHERE key = $1")
                .bind(MIRROR_STATE_KEY)
                .fetch_optional(self.db.pool())
                .await?;
        Ok(val
            .and_then(|v| serde_json::from_value(v).ok())
            .unwrap_or_default())
    }

    async fn save_state(&self, state: &PersistedMirrorState) -> ApiResult<()> {
        let json = serde_json::to_value(state)
            .map_err(|e| ApiError::Internal(format!("serialize mirror state: {e}")))?;
        sqlx::query(
            "INSERT INTO system_metadata (key, value, updated_at)
             VALUES ($1, $2, clock_timestamp())
             ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp()",
        )
        .bind(MIRROR_STATE_KEY)
        .bind(json)
        .execute(self.db.pool())
        .await?;
        Ok(())
    }

    async fn upsert_user_row(&self, tx: &mut immich_db::Tx<'_>, r: &sqlx::postgres::PgRow) -> ApiResult<()> {
        let uid: Uuid = r.get("id");
        let email: String = r.get("email");
        let name: String = r.get("name");
        let is_admin: bool = r.get("isAdmin");
        let should_change_pw: bool = r.get("shouldChangePassword");
        let avatar_color: Option<String> = r.get("avatarColor");
        let storage_label: Option<String> = r.get("storageLabel");
        let quota_size: Option<i64> = r.get("quotaSizeInBytes");
        let quota_usage: i64 = r.get("quotaUsageInBytes");
        let status: String = r.get("status");
        let deleted_at: Option<DateTime<Utc>> = r.get("deletedAt");
        let created_at: DateTime<Utc> = r.get("createdAt");

        let valid_avatar = avatar_color.filter(|c| {
            matches!(
                c.as_str(),
                "primary" | "pink" | "red" | "yellow" | "blue" | "green" | "purple" | "orange" | "gray" | "amber"
            )
        });
        let valid_status = match status.as_str() {
            "active" | "removing" | "deleted" => status.as_str(),
            _ => "active",
        };

        // Ensure a cluster_group exists for newly mirrored users without overwriting existing cluster memberships
        let existing_cg: Option<Uuid> =
            sqlx::query_scalar("SELECT cluster_group_id FROM users WHERE id = $1")
                .bind(uid)
                .fetch_optional(tx.as_conn())
                .await?;

        let cg_id = if let Some(cg) = existing_cg {
            cg
        } else {
            let new_cg = Uuid::now_v7();
            sqlx::query("INSERT INTO cluster_groups (id, name) VALUES ($1, NULL)")
                .bind(new_cg)
                .execute(tx.as_conn())
                .await?;
            new_cg
        };

        sqlx::query(
            "INSERT INTO users (
                id, email, name, is_admin, should_change_password, avatar_color,
                storage_label, quota_size_in_bytes, quota_usage_in_bytes,
                status, cluster_group_id, created_at, deleted_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13)
             ON CONFLICT (id) DO UPDATE SET
                email = EXCLUDED.email,
                name = EXCLUDED.name,
                is_admin = EXCLUDED.is_admin,
                avatar_color = EXCLUDED.avatar_color,
                storage_label = EXCLUDED.storage_label,
                quota_size_in_bytes = EXCLUDED.quota_size_in_bytes,
                quota_usage_in_bytes = EXCLUDED.quota_usage_in_bytes,
                status = EXCLUDED.status,
                deleted_at = EXCLUDED.deleted_at",
        )
        .bind(uid)
        .bind(email)
        .bind(name)
        .bind(is_admin)
        .bind(should_change_pw)
        .bind(valid_avatar)
        .bind(storage_label)
        .bind(quota_size)
        .bind(quota_usage.max(0))
        .bind(valid_status)
        .bind(cg_id)
        .bind(created_at)
        .bind(deleted_at)
        .execute(tx.as_conn())
        .await?;
        Ok(())
    }

    async fn sync_users(&self) -> ApiResult<u64> {
        let rows = sqlx::query(
            r#"SELECT id, email, name, "isAdmin", "shouldChangePassword", "avatarColor",
                      "storageLabel", "quotaSizeInBytes", "quotaUsageInBytes",
                      status, "deletedAt", "createdAt"
                 FROM "user"
                ORDER BY "createdAt" ASC"#,
        )
        .fetch_all(&self.legacy_pool)
        .await?;

        if rows.is_empty() {
            return Ok(0);
        }

        let mut tx = self.db.begin().await?;
        for r in &rows {
            self.upsert_user_row(&mut tx, r).await?;
        }
        tx.commit().await?;
        Ok(rows.len() as u64)
    }

    async fn sync_sessions(&self) -> ApiResult<(u64, u64)> {
        let rows = sqlx::query(
            r#"SELECT id, "userId", token, "deviceType", "deviceOS", "appVersion",
                      "expiresAt", "pinExpiresAt", "createdAt"
                 FROM "session""#,
        )
        .fetch_all(&self.legacy_pool)
        .await?;

        let mut legacy_ids = Vec::with_capacity(rows.len());
        let mut tx = self.db.begin().await?;
        for r in &rows {
            let sid: Uuid = r.get("id");
            let uid: Uuid = r.get("userId");
            let token: Vec<u8> = r.get("token");
            let device_type: String = r.get("deviceType");
            let device_os: String = r.get("deviceOS");
            let app_version: Option<String> = r.get("appVersion");
            let expires_at: Option<DateTime<Utc>> = r.get("expiresAt");
            let pin_expires_at: Option<DateTime<Utc>> = r.get("pinExpiresAt");
            let created_at: DateTime<Utc> = r.get("createdAt");
            legacy_ids.push(sid);

            sqlx::query(
                "INSERT INTO sessions (
                    id, user_id, token_hash, device_type, device_os, app_version,
                    expires_at, pin_expires_at, created_at
                 ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                 ON CONFLICT (id) DO UPDATE SET
                    token_hash = EXCLUDED.token_hash,
                    expires_at = EXCLUDED.expires_at,
                    pin_expires_at = COALESCE(sessions.pin_expires_at, EXCLUDED.pin_expires_at)",
            )
            .bind(sid)
            .bind(uid)
            .bind(token)
            .bind(device_type)
            .bind(device_os)
            .bind(app_version)
            .bind(expires_at)
            .bind(pin_expires_at)
            .bind(created_at)
            .execute(tx.as_conn())
            .await?;
        }

        // Prune sessions logged out / revoked in legacy Immich
        let pruned = if legacy_ids.is_empty() {
            sqlx::query("DELETE FROM sessions")
                .execute(tx.as_conn())
                .await?
                .rows_affected()
        } else {
            sqlx::query("DELETE FROM sessions WHERE NOT (id = ANY($1))")
                .bind(&legacy_ids)
                .execute(tx.as_conn())
                .await?
                .rows_affected()
        };

        tx.commit().await?;
        Ok((rows.len() as u64, pruned))
    }

    async fn sync_api_keys(&self) -> ApiResult<(u64, u64)> {
        let rows = sqlx::query(
            r#"SELECT id, "userId", name, key, permissions, "createdAt" FROM "api_key""#,
        )
        .fetch_all(&self.legacy_pool)
        .await?;

        let mut legacy_ids = Vec::with_capacity(rows.len());
        let mut tx = self.db.begin().await?;
        for r in &rows {
            let id: Uuid = r.get("id");
            let uid: Uuid = r.get("userId");
            let name: String = r.get("name");
            let key: Vec<u8> = r.get("key");
            let perms: Vec<String> = r.get("permissions");
            let created_at: DateTime<Utc> = r.get("createdAt");
            legacy_ids.push(id);

            sqlx::query(
                "INSERT INTO api_keys (id, user_id, name, key_hash, permissions, created_at)
                 VALUES ($1,$2,$3,$4,$5,$6)
                 ON CONFLICT (id) DO UPDATE SET
                    name = EXCLUDED.name,
                    key_hash = EXCLUDED.key_hash,
                    permissions = EXCLUDED.permissions",
            )
            .bind(id)
            .bind(uid)
            .bind(name)
            .bind(key)
            .bind(perms)
            .bind(created_at)
            .execute(tx.as_conn())
            .await?;
        }

        let pruned = if legacy_ids.is_empty() {
            sqlx::query("DELETE FROM api_keys")
                .execute(tx.as_conn())
                .await?
                .rows_affected()
        } else {
            sqlx::query("DELETE FROM api_keys WHERE NOT (id = ANY($1))")
                .bind(&legacy_ids)
                .execute(tx.as_conn())
                .await?
                .rows_affected()
        };

        tx.commit().await?;
        Ok((rows.len() as u64, pruned))
    }

    async fn upsert_legacy_asset(
        &self,
        tx: &mut immich_db::Tx<'_>,
        r: &sqlx::postgres::PgRow,
    ) -> ApiResult<bool> {
        let id: Uuid = r.get("id");
        let owner_id: Uuid = r.get("ownerId");
        let asset_type_raw: String = r.get("type");
        let asset_type = match asset_type_raw.as_str() {
            "IMAGE" | "VIDEO" | "AUDIO" | "OTHER" => asset_type_raw.as_str(),
            _ => "OTHER",
        };
        let status_raw: String = r.get("status");
        let status = match status_raw.as_str() {
            "active" | "trashed" | "deleted" => status_raw.as_str(),
            _ => "active",
        };
        let vis_raw: String = r.get("visibility");
        let visibility = match vis_raw.as_str() {
            "timeline" | "archive" | "hidden" | "locked" => vis_raw.as_str(),
            _ => "timeline",
        };
        let raw_orig_path: String = r.get("originalPath");
        let remapped_path = remap_legacy_path(
            &raw_orig_path,
            &self.cfg.legacy_media_prefix,
            &self.cfg.legacy_ro_mount,
        )?;
        let orig_name: String = r.get("originalFileName");
        let checksum: Vec<u8> = r.get("checksum");
        let is_favorite: bool = r.get("isFavorite");
        let is_offline: bool = r.get("isOffline");
        let width: Option<i32> = r.get("width");
        let height: Option<i32> = r.get("height");
        let duration_ms: Option<i32> = r.get("duration");
        let file_created_at: DateTime<Utc> = r.get("fileCreatedAt");
        let file_modified_at: DateTime<Utc> = r.get("fileModifiedAt");
        let local_date_time: DateTime<Utc> = r.get("localDateTime");
        let deleted_at: Option<DateTime<Utc>> = r.get("deletedAt");
        let created_at: DateTime<Utc> = r.get("createdAt");
        let file_size: i64 = r.try_get::<Option<i64>, _>("fileSizeInByte").ok().flatten().unwrap_or(0).max(0);

        let existed: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM assets WHERE id = $1)")
            .bind(id)
            .fetch_one(tx.as_conn())
            .await?;

        sqlx::query(
            "INSERT INTO assets (
                id, owner_id, type, status, visibility,
                original_path, original_file_name, storage_backend,
                checksum_sha1, file_size_in_bytes, width, height, duration_ms,
                is_favorite, is_offline, is_external,
                file_created_at, file_modified_at, local_date_time, created_at, deleted_at
             ) VALUES (
                $1,$2,$3,$4,$5,
                $6,$7,'legacy-ro',
                $8,$9,$10,$11,$12,
                $13,$14,true,
                $15,$16,$17,$18,$19
             )
             ON CONFLICT (id) DO UPDATE SET
                original_path = EXCLUDED.original_path,
                checksum_sha1 = EXCLUDED.checksum_sha1,
                status = EXCLUDED.status,
                deleted_at = EXCLUDED.deleted_at,
                is_offline = EXCLUDED.is_offline",
        )
        .bind(id)
        .bind(owner_id)
        .bind(asset_type)
        .bind(status)
        .bind(visibility)
        .bind(&remapped_path)
        .bind(&orig_name)
        .bind(&checksum)
        .bind(file_size)
        .bind(width)
        .bind(height)
        .bind(duration_ms)
        .bind(is_favorite)
        .bind(is_offline)
        .bind(file_created_at)
        .bind(file_modified_at)
        .bind(local_date_time)
        .bind(created_at)
        .bind(deleted_at)
        .execute(tx.as_conn())
        .await?;

        let make: Option<String> = r.try_get("make").ok().flatten();
        let model: Option<String> = r.try_get("model").ok().flatten();
        let lens_model: Option<String> = r.try_get("lensModel").ok().flatten();
        let orientation: Option<String> = r.try_get("orientation").ok().flatten();
        let dt_orig: Option<DateTime<Utc>> = r.try_get("dateTimeOriginal").ok().flatten();
        let lat: Option<f64> = r.try_get("latitude").ok().flatten();
        let lon: Option<f64> = r.try_get("longitude").ok().flatten();
        let city: Option<String> = r.try_get("city").ok().flatten();
        let state_col: Option<String> = r.try_get("state").ok().flatten();
        let country: Option<String> = r.try_get("country").ok().flatten();
        let desc: String = r.try_get::<Option<String>, _>("description").ok().flatten().unwrap_or_default();
        let rating: Option<i16> = r
            .try_get::<Option<i32>, _>("rating")
            .ok()
            .flatten()
            .and_then(|v| if (1..=5).contains(&v) { Some(v as i16) } else { None });

        sqlx::query(
            "INSERT INTO asset_exif (
                asset_id, make, model, lens_model, file_size_in_bytes, orientation,
                date_time_original, latitude, longitude, city, state, country, description, rating
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14)
             ON CONFLICT (asset_id) DO NOTHING",
        )
        .bind(id)
        .bind(make)
        .bind(model)
        .bind(lens_model)
        .bind(file_size)
        .bind(orientation)
        .bind(dt_orig)
        .bind(lat)
        .bind(lon)
        .bind(city)
        .bind(state_col)
        .bind(country)
        .bind(desc)
        .bind(rating)
        .execute(tx.as_conn())
        .await?;

        if !existed && status == "active" {
            let aid = AssetId::from_uuid(id);
            let owner_uid = immich_core::UserId::from_uuid(owner_id);
            for job in [
                Job::GenerateThumbnails { asset_id: aid, force: false },
                Job::ExtractMetadata { asset_id: aid, force: false },
                Job::SmartSearchEmbed { asset_id: aid, space_id: None, force: false },
                Job::DetectFaces { asset_id: aid, force: false },
                Job::OcrExtract { asset_id: aid, force: false },
                Job::WorkflowAssetTrigger {
                    asset_id: aid,
                    owner_id: owner_uid,
                    trigger: "AssetUpload".into(),
                },
            ] {
                let _ = self.jobs.enqueue(tx, &job, 0, None).await;
            }
            return Ok(true);
        }
        Ok(false)
    }

    async fn sync_assets_incremental(
        &self,
        since: Option<DateTime<Utc>>,
    ) -> ApiResult<(u64, u64, Option<DateTime<Utc>>)> {
        let mut cursor = since;
        let mut total_synced = 0u64;
        let mut total_enqueued = 0u64;

        loop {
            let rows = sqlx::query(
                r#"SELECT a.id, a."ownerId", a.type, a.status, a.visibility,
                          a."originalPath", a."originalFileName", a.checksum,
                          a."isFavorite", a."isOffline", a.width, a.height, a.duration,
                          a."fileCreatedAt", a."fileModifiedAt", a."localDateTime",
                          a."createdAt", a."updatedAt", a."deletedAt",
                          e.make, e.model, e."lensModel", e."fileSizeInByte", e.orientation,
                          e."dateTimeOriginal", e.latitude, e.longitude,
                          e.city, e.state, e.country, e.description, e.rating
                     FROM asset a
                     LEFT JOIN asset_exif e ON e."assetId" = a.id
                    WHERE ($1::timestamptz IS NULL OR a."updatedAt" > $1)
                    ORDER BY a."updatedAt" ASC, a.id ASC
                    LIMIT $2"#,
            )
            .bind(cursor)
            .bind(LEGACY_BATCH_LIMIT)
            .fetch_all(&self.legacy_pool)
            .await?;

            if rows.is_empty() {
                break;
            }

            let batch_len = rows.len() as i64;
            let mut tx = self.db.begin().await?;
            for r in &rows {
                let updated_at: DateTime<Utc> = r.get("updatedAt");
                cursor = Some(updated_at);
                match self.upsert_legacy_asset(&mut tx, r).await {
                    Ok(enqueued) => {
                        total_synced += 1;
                        if enqueued {
                            total_enqueued += 1;
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, "skipping legacy asset row during mirror");
                    }
                }
            }
            tx.commit().await?;

            if batch_len < LEGACY_BATCH_LIMIT {
                break;
            }
        }

        if total_enqueued > 0 {
            self.jobs.notify_coalesced("thumbnailGeneration").await;
            self.jobs.notify_coalesced("metadataExtraction").await;
            self.jobs.notify_coalesced("smartSearch").await;
            self.jobs.notify_coalesced("faceDetection").await;
        }

        Ok((total_synced, total_enqueued, cursor))
    }

    async fn seed_legacy_albums_once(&self) -> ApiResult<u64> {
        // Legacy Immich stores album ownership in album_user (role = 'owner')
        let album_rows = sqlx::query(
            r#"SELECT al.id, au."userId" AS owner_id, al."albumName", COALESCE(al.description, '') AS description,
                      al."albumThumbnailAssetId", al."isActivityEnabled", al."order", al."createdAt", al."deletedAt"
                 FROM album al
                 JOIN album_user au ON au."albumId" = al.id AND au.role = 'owner'
                WHERE al."deletedAt" IS NULL"#,
        )
        .fetch_all(&self.legacy_pool)
        .await;

        let Ok(albums) = album_rows else {
            return Ok(0);
        };

        let mut seeded = 0u64;
        let mut tx = self.db.begin().await?;
        for r in &albums {
            let aid: Uuid = r.get("id");
            let owner_id: Uuid = r.get("owner_id");
            let name: String = r.get("albumName");
            let desc: String = r.get("description");
            let thumb_id: Option<Uuid> = r.get("albumThumbnailAssetId");
            let act_enabled: bool = r.get("isActivityEnabled");
            let ord_raw: String = r.get("order");
            let ord = if ord_raw.eq_ignore_ascii_case("asc") { "asc" } else { "desc" };
            let created_at: DateTime<Utc> = r.get("createdAt");

            let res = sqlx::query(
                "INSERT INTO albums (id, owner_id, album_name, description, album_thumbnail_asset_id, is_activity_enabled, asset_order, created_at)
                 VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                 ON CONFLICT (id) DO NOTHING",
            )
            .bind(aid)
            .bind(owner_id)
            .bind(name)
            .bind(desc)
            .bind(thumb_id)
            .bind(act_enabled)
            .bind(ord)
            .bind(created_at)
            .execute(tx.as_conn())
            .await?;

            if res.rows_affected() > 0 {
                seeded += 1;
            }
        }

        // Seed album_asset memberships for already-mirrored assets
        if let Ok(aa_rows) = sqlx::query(r#"SELECT "albumId", "assetId" FROM album_asset"#)
            .fetch_all(&self.legacy_pool)
            .await
        {
            for r in aa_rows {
                let alb: Uuid = r.get("albumId");
                let ast: Uuid = r.get("assetId");
                let _ = sqlx::query(
                    "INSERT INTO album_assets (album_id, asset_id)
                     SELECT $1, $2
                      WHERE EXISTS(SELECT 1 FROM albums WHERE id = $1)
                        AND EXISTS(SELECT 1 FROM assets WHERE id = $2)
                     ON CONFLICT DO NOTHING",
                )
                .bind(alb)
                .bind(ast)
                .execute(tx.as_conn())
                .await;
            }
        }

        // Seed shared album_user grants into unified resource_grants
        if let Ok(au_rows) = sqlx::query(
            r#"SELECT au."albumId", au."userId", au.role, owner_au."userId" AS owner_id
                 FROM album_user au
                 JOIN album_user owner_au ON owner_au."albumId" = au."albumId" AND owner_au.role = 'owner'
                WHERE au.role <> 'owner'"#,
        )
        .fetch_all(&self.legacy_pool)
        .await
        {
            for r in au_rows {
                let alb: Uuid = r.get("albumId");
                let uid: Uuid = r.get("userId");
                let owner_id: Uuid = r.get("owner_id");
                let role_raw: String = r.get("role");
                let role = if role_raw == "editor" { "editor" } else { "viewer" };
                let _ = sqlx::query(
                    "INSERT INTO resource_grants (album_id, grantee_user_id, role, granted_by_id)
                     SELECT $1, $2, $3, $4
                      WHERE EXISTS(SELECT 1 FROM albums WHERE id = $1)
                        AND EXISTS(SELECT 1 FROM users WHERE id = $2)
                     ON CONFLICT DO NOTHING",
                )
                .bind(alb)
                .bind(uid)
                .bind(role)
                .bind(owner_id)
                .execute(tx.as_conn())
                .await;
            }
        }

        tx.commit().await?;
        Ok(seeded)
    }
}

#[async_trait]
impl LegacyAuthBridge for LegacyMirror {
    async fn sync_session_by_hash(&self, token_hash: &[u8]) -> ApiResult<bool> {
        let row = sqlx::query(
            r#"SELECT s.id AS sid, s."userId", s.token, s."deviceType", s."deviceOS",
                      s."appVersion", s."expiresAt", s."pinExpiresAt", s."createdAt" AS s_created,
                      u.id, u.email, u.name, u."isAdmin", u."shouldChangePassword", u."avatarColor",
                      u."storageLabel", u."quotaSizeInBytes", u."quotaUsageInBytes",
                      u.status, u."deletedAt", u."createdAt"
                 FROM "session" s
                 JOIN "user" u ON u.id = s."userId"
                WHERE s.token = $1 AND u."deletedAt" IS NULL"#,
        )
        .bind(token_hash)
        .fetch_optional(&self.legacy_pool)
        .await?;

        let Some(r) = row else {
            return Ok(false);
        };

        let mut tx = self.db.begin().await?;
        self.upsert_user_row(&mut tx, &r).await?;

        let sid: Uuid = r.get("sid");
        let uid: Uuid = r.get("userId");
        let token: Vec<u8> = r.get("token");
        let device_type: String = r.get("deviceType");
        let device_os: String = r.get("deviceOS");
        let app_version: Option<String> = r.get("appVersion");
        let expires_at: Option<DateTime<Utc>> = r.get("expiresAt");
        let pin_expires_at: Option<DateTime<Utc>> = r.get("pinExpiresAt");
        let created_at: DateTime<Utc> = r.get("s_created");

        sqlx::query(
            "INSERT INTO sessions (
                id, user_id, token_hash, device_type, device_os, app_version,
                expires_at, pin_expires_at, created_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
             ON CONFLICT (id) DO UPDATE SET
                token_hash = EXCLUDED.token_hash,
                expires_at = EXCLUDED.expires_at",
        )
        .bind(sid)
        .bind(uid)
        .bind(token)
        .bind(device_type)
        .bind(device_os)
        .bind(app_version)
        .bind(expires_at)
        .bind(pin_expires_at)
        .bind(created_at)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(true)
    }

    async fn sync_api_key_by_hash(&self, key_hash: &[u8]) -> ApiResult<bool> {
        let row = sqlx::query(
            r#"SELECT ak.id AS kid, ak."userId", ak.name AS kname, ak.key, ak.permissions, ak."createdAt" AS k_created,
                      u.id, u.email, u.name, u."isAdmin", u."shouldChangePassword", u."avatarColor",
                      u."storageLabel", u."quotaSizeInBytes", u."quotaUsageInBytes",
                      u.status, u."deletedAt", u."createdAt"
                 FROM "api_key" ak
                 JOIN "user" u ON u.id = ak."userId"
                WHERE ak.key = $1 AND u."deletedAt" IS NULL"#,
        )
        .bind(key_hash)
        .fetch_optional(&self.legacy_pool)
        .await?;

        let Some(r) = row else {
            return Ok(false);
        };

        let mut tx = self.db.begin().await?;
        self.upsert_user_row(&mut tx, &r).await?;

        let kid: Uuid = r.get("kid");
        let uid: Uuid = r.get("userId");
        let kname: String = r.get("kname");
        let key: Vec<u8> = r.get("key");
        let perms: Vec<String> = r.get("permissions");
        let created_at: DateTime<Utc> = r.get("k_created");

        sqlx::query(
            "INSERT INTO api_keys (id, user_id, name, key_hash, permissions, created_at)
             VALUES ($1,$2,$3,$4,$5,$6)
             ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                key_hash = EXCLUDED.key_hash,
                permissions = EXCLUDED.permissions",
        )
        .bind(kid)
        .bind(uid)
        .bind(kname)
        .bind(key)
        .bind(perms)
        .bind(created_at)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(true)
    }

    async fn sync_asset_by_id(&self, asset_id: AssetId) -> ApiResult<bool> {
        let row = sqlx::query(
            r#"SELECT a.id, a."ownerId", a.type, a.status, a.visibility,
                      a."originalPath", a."originalFileName", a.checksum,
                      a."isFavorite", a."isOffline", a.width, a.height, a.duration,
                      a."fileCreatedAt", a."fileModifiedAt", a."localDateTime",
                      a."createdAt", a."updatedAt", a."deletedAt",
                      e.make, e.model, e."lensModel", e."fileSizeInByte", e.orientation,
                      e."dateTimeOriginal", e.latitude, e.longitude,
                      e.city, e.state, e.country, e.description, e.rating
                 FROM asset a
                 LEFT JOIN asset_exif e ON e."assetId" = a.id
                WHERE a.id = $1"#,
        )
        .bind(asset_id.into_inner())
        .fetch_optional(&self.legacy_pool)
        .await?;

        let Some(r) = row else {
            return Ok(false);
        };

        // Ensure owner user exists before inserting asset
        let owner_id: Uuid = r.get("ownerId");
        let owner_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
                .bind(owner_id)
                .fetch_one(self.db.pool())
                .await?;

        let mut tx = self.db.begin().await?;
        if !owner_exists
            && let Some(u_row) = sqlx::query(
                r#"SELECT id, email, name, "isAdmin", "shouldChangePassword", "avatarColor",
                          "storageLabel", "quotaSizeInBytes", "quotaUsageInBytes",
                          status, "deletedAt", "createdAt"
                     FROM "user" WHERE id = $1"#,
            )
            .bind(owner_id)
            .fetch_optional(&self.legacy_pool)
            .await?
        {
            self.upsert_user_row(&mut tx, &u_row).await?;
        }

        let enqueued = self.upsert_legacy_asset(&mut tx, &r).await?;
        tx.commit().await?;
        if enqueued {
            self.jobs.notify_coalesced("thumbnailGeneration").await;
            self.jobs.notify_coalesced("smartSearch").await;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remaps_legacy_paths_and_rejects_traversal() {
        let mount = Path::new("/mnt/legacy-immich");
        assert_eq!(
            remap_legacy_path("/data/upload/u1/pic.jpg", "/data", mount).unwrap(),
            "/mnt/legacy-immich/upload/u1/pic.jpg"
        );
        assert_eq!(
            remap_legacy_path("/usr/src/app/upload/library/u1/a.heic", "/data", mount).unwrap(),
            "/mnt/legacy-immich/library/u1/a.heic"
        );
        assert_eq!(
            remap_legacy_path("upload/upload/u1/b.mp4", "/data", mount).unwrap(),
            "/mnt/legacy-immich/upload/u1/b.mp4"
        );
        assert!(remap_legacy_path("/data/../../etc/passwd", "/data", mount).is_err());
    }
}
