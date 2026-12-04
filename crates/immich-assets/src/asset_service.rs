use async_trait::async_trait;
use chrono::{DateTime, Utc};
use immich_core::dtos::{format_duration_ms, AssetExifDto, AssetResponseDto};
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, AssetFileType, AssetId, AssetIngest, AssetStatus,
    AssetType, AssetVisibility, Clock, DomainEvent, EventBus, IngestOutcome, Job, LibraryId,
    Permission, Principal, ResourceKind, StagedUpload, SystemClock, UserId,
};
use immich_db::{lock_assets, unlock_assets, Db, JobQueue};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkUploadCheckItem {
    pub id: String,
    pub checksum: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BulkUploadAction {
    Accept,
    Reject,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BulkUploadReason {
    Duplicate,
    UnsupportedFormat,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkUploadCheckResult {
    pub id: String,
    pub action: BulkUploadAction,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<BulkUploadReason>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub asset_id: Option<AssetId>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_trashed: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAssetDto {
    pub is_favorite: Option<bool>,
    pub visibility: Option<AssetVisibility>,
    pub description: Option<String>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub rating: Option<i16>,
    pub is_offline: Option<bool>,
    #[serde(default)]
    pub live_photo_video_id: Option<Option<AssetId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BulkUpdateAssetsDto {
    pub ids: Vec<AssetId>,
    pub is_favorite: Option<bool>,
    pub visibility: Option<AssetVisibility>,
    pub date_time_original: Option<DateTime<Utc>>,
    pub latitude: Option<f64>,
    pub longitude: Option<f64>,
    pub rating: Option<i16>,
    pub time_zone: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CopyAssetDto {
    pub source_id: AssetId,
    pub target_id: AssetId,
    #[serde(default = "default_true")]
    pub albums: bool,
    #[serde(default = "default_true")]
    pub favorite: bool,
    #[serde(default = "default_true")]
    pub shared_links: bool,
    #[serde(default = "default_true")]
    pub stack: bool,
    #[serde(default = "default_true")]
    pub metadata: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetStatisticsFilter {
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub visibility: Option<AssetVisibility>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetStatisticsDto {
    pub images: i64,
    pub videos: i64,
    pub total: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataDto {
    pub key: String,
    pub value: Value,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetMetadataUpsertItem {
    pub key: String,
    pub value: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetFileDto {
    pub id: Uuid,
    pub asset_id: AssetId,
    #[serde(rename = "type")]
    pub file_type: AssetFileType,
    pub path: String,
    pub is_edited: bool,
    pub is_progressive: bool,
    pub is_transparent: bool,
    pub file_size_in_bytes: i64,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct AssetService {
    db: Db,
    jobs: JobQueue,
    events: Arc<dyn EventBus>,
    clock: Arc<dyn Clock>,
    access: Option<Arc<dyn AccessEvaluator>>,
}

impl AssetService {
    pub fn new(db: Db, jobs: JobQueue, events: Arc<dyn EventBus>, clock: Arc<dyn Clock>) -> Self {
        Self {
            db,
            jobs,
            events,
            clock,
            access: None,
        }
    }

    pub fn with_system_clock(db: Db, jobs: JobQueue, events: Arc<dyn EventBus>) -> Self {
        Self::new(db, jobs, events, Arc::new(SystemClock))
    }

    pub fn with_access(mut self, access: Arc<dyn AccessEvaluator>) -> Self {
        self.access = Some(access);
        self
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    pub async fn bulk_upload_check(
        &self,
        principal: &Principal,
        items: &[BulkUploadCheckItem],
    ) -> ApiResult<Vec<BulkUploadCheckResult>> {
        if principal.is_shared_link() {
            let link = principal.shared_link.as_ref().expect("checked");
            if !link.allow_upload {
                return Err(ApiError::Forbidden("shared link does not allow uploads".into()));
            }
        } else if !principal.has_permission(Permission::AssetUpload) {
            return Err(ApiError::Forbidden("missing asset.upload permission".into()));
        }

        if items.is_empty() {
            return Ok(Vec::new());
        }

        let mut decoded_checksums: Vec<Vec<u8>> = Vec::with_capacity(items.len());
        let mut device_asset_ids: Vec<String> = Vec::with_capacity(items.len());
        for item in items {
            let raw_sha1 = decode_sha1_checksum(&item.checksum)?;
            decoded_checksums.push(raw_sha1);
            device_asset_ids.push(item.id.clone());
        }

        let rows = sqlx::query(
            "SELECT id, checksum_sha1, device_asset_id, status
               FROM assets
              WHERE owner_id = $1
                AND status <> 'deleted'
                AND library_id IS NULL
                AND (checksum_sha1 = ANY($2) OR (device_asset_id <> '' AND device_asset_id = ANY($3)))",
        )
        .bind(principal.user_id.into_inner())
        .bind(&decoded_checksums)
        .bind(&device_asset_ids)
        .fetch_all(self.db.pool())
        .await?;

        let mut by_checksum: HashMap<Vec<u8>, (AssetId, bool)> = HashMap::new();
        let mut by_device_pair: HashMap<(String, Vec<u8>), (AssetId, bool)> = HashMap::new();
        for row in rows {
            let id = AssetId::from_uuid(row.get("id"));
            let csum: Vec<u8> = row.get("checksum_sha1");
            let dev_aid: String = row.get("device_asset_id");
            let status: String = row.get("status");
            let is_trashed = status == "trashed";
            if !dev_aid.is_empty() {
                by_device_pair.insert((dev_aid, csum.clone()), (id, is_trashed));
            }
            by_checksum.entry(csum).or_insert((id, is_trashed));
        }

        let mut results = Vec::with_capacity(items.len());
        for (item, csum) in items.iter().zip(decoded_checksums) {
            let matched = by_device_pair
                .get(&(item.id.clone(), csum.clone()))
                .or_else(|| by_checksum.get(&csum));

            if let Some(&(asset_id, is_trashed)) = matched {
                results.push(BulkUploadCheckResult {
                    id: item.id.clone(),
                    action: BulkUploadAction::Reject,
                    reason: Some(BulkUploadReason::Duplicate),
                    asset_id: Some(asset_id),
                    is_trashed: Some(is_trashed),
                });
            } else {
                results.push(BulkUploadCheckResult {
                    id: item.id.clone(),
                    action: BulkUploadAction::Accept,
                    reason: None,
                    asset_id: None,
                    is_trashed: None,
                });
            }
        }

        Ok(results)
    }

    pub async fn get_asset(
        &self,
        principal: &Principal,
        asset_id: AssetId,
    ) -> ApiResult<AssetResponseDto> {
        let now = self.clock.now();
        self.ensure_asset_readable(principal, asset_id, now).await?;

        let mut dto = fetch_asset_dto(self.db.pool(), asset_id)
            .await?
            .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

        if !principal.show_exif() {
            dto.exif_info = None;
        }
        Ok(dto)
    }

    pub async fn update_asset(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        dto: UpdateAssetDto,
    ) -> ApiResult<AssetResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot modify assets".into()));
        }
        if !principal.has_permission(Permission::AssetUpdate) {
            return Err(ApiError::Forbidden("missing asset.update permission".into()));
        }
        if let Some(r) = dto.rating
            && !(1..=5).contains(&r)
        {
            return Err(ApiError::BadRequest("rating must be between 1 and 5".into()));
        }

        let now = self.clock.now();
        let owner_id = principal.user_id.into_inner();

        let existing = sqlx::query(
            "SELECT owner_id, status, visibility FROM assets WHERE id = $1 AND status <> 'deleted'",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

        let row_owner: Uuid = existing.get("owner_id");
        if row_owner != owner_id {
            return Err(ApiError::NotFound("Asset not found or no write access".into()));
        }
        let current_vis_str: String = existing.get("visibility");
        let current_vis = parse_visibility(&current_vis_str);

        if current_vis == AssetVisibility::Locked && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "locked assets require an active PIN-unlocked session".into(),
            ));
        }

        // Route visibility transitions involving Locked exclusively through immich_db::lock_assets / unlock_assets
        let mut visibility_handled_by_vault = false;
        let mut locked_now = false;
        if let Some(target_vis) = dto.visibility {
            if target_vis == AssetVisibility::Locked && current_vis != AssetVisibility::Locked {
                lock_assets(&self.db, principal, &[asset_id], now).await?;
                visibility_handled_by_vault = true;
                locked_now = true;
            } else if target_vis != AssetVisibility::Locked && current_vis == AssetVisibility::Locked
            {
                unlock_assets(&self.db, principal, &[asset_id], target_vis, now).await?;
                visibility_handled_by_vault = true;
            }
        }

        let mut changed_fields = Vec::new();
        let mut tx = self.db.begin().await?;

        if let Some(fav) = dto.is_favorite {
            sqlx::query("UPDATE assets SET is_favorite = $2 WHERE id = $1 AND owner_id = $3")
                .bind(asset_id.into_inner())
                .bind(fav)
                .bind(owner_id)
                .execute(tx.as_conn())
                .await?;
            changed_fields.push("isFavorite".to_string());
        }

        if let Some(offline) = dto.is_offline {
            sqlx::query("UPDATE assets SET is_offline = $2 WHERE id = $1 AND owner_id = $3")
                .bind(asset_id.into_inner())
                .bind(offline)
                .bind(owner_id)
                .execute(tx.as_conn())
                .await?;
            changed_fields.push("isOffline".to_string());
        }

        if let Some(lp_vid) = dto.live_photo_video_id {
            sqlx::query(
                "UPDATE assets SET live_photo_video_id = $2 WHERE id = $1 AND owner_id = $3",
            )
            .bind(asset_id.into_inner())
            .bind(lp_vid.map(|v| v.into_inner()))
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;
            changed_fields.push("livePhotoVideoId".to_string());
        }

        if let Some(target_vis) = dto.visibility {
            if !visibility_handled_by_vault {
                sqlx::query("UPDATE assets SET visibility = $2 WHERE id = $1 AND owner_id = $3")
                    .bind(asset_id.into_inner())
                    .bind(target_vis.as_str())
                    .bind(owner_id)
                    .execute(tx.as_conn())
                    .await?;
            }
            changed_fields.push("visibility".to_string());
        }

        if let Some(dt) = dto.date_time_original {
            sqlx::query("UPDATE assets SET local_date_time = $2 WHERE id = $1 AND owner_id = $3")
                .bind(asset_id.into_inner())
                .bind(dt)
                .bind(owner_id)
                .execute(tx.as_conn())
                .await?;
            sqlx::query(
                "INSERT INTO asset_exif (asset_id, date_time_original)
                 VALUES ($1, $2)
                 ON CONFLICT (asset_id) DO UPDATE SET date_time_original = EXCLUDED.date_time_original",
            )
            .bind(asset_id.into_inner())
            .bind(dt)
            .execute(tx.as_conn())
            .await?;
            changed_fields.push("dateTimeOriginal".to_string());
        }

        if dto.description.is_some()
            || dto.latitude.is_some()
            || dto.longitude.is_some()
            || dto.rating.is_some()
        {
            sqlx::query(
                "INSERT INTO asset_exif (asset_id, description, latitude, longitude, rating)
                 VALUES ($1, COALESCE($2, ''), $3, $4, $5)
                 ON CONFLICT (asset_id) DO UPDATE SET
                    description = COALESCE($2, asset_exif.description),
                    latitude = COALESCE($3, asset_exif.latitude),
                    longitude = COALESCE($4, asset_exif.longitude),
                    rating = COALESCE($5, asset_exif.rating)",
            )
            .bind(asset_id.into_inner())
            .bind(dto.description.as_deref())
            .bind(dto.latitude)
            .bind(dto.longitude)
            .bind(dto.rating)
            .execute(tx.as_conn())
            .await?;

            if dto.description.is_some() {
                changed_fields.push("description".to_string());
            }
            if dto.latitude.is_some() || dto.longitude.is_some() {
                changed_fields.push("location".to_string());
            }
            if dto.rating.is_some() {
                changed_fields.push("rating".to_string());
            }
        }

        tx.commit().await?;

        if locked_now {
            self.events
                .publish(DomainEvent::AssetLocked {
                    asset_ids: vec![asset_id],
                    owner_id: principal.user_id,
                })
                .await?;
        } else if !changed_fields.is_empty() {
            self.events
                .publish(DomainEvent::AssetChanged {
                    asset_id,
                    owner_id: principal.user_id,
                    changed_fields,
                })
                .await?;
        }

        fetch_asset_dto(self.db.pool(), asset_id)
            .await?
            .ok_or_else(|| ApiError::NotFound("Asset not found".into()))
    }

    pub async fn update_assets_bulk(
        &self,
        principal: &Principal,
        dto: BulkUpdateAssetsDto,
    ) -> ApiResult<u64> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot modify assets".into()));
        }
        if !principal.has_permission(Permission::AssetUpdate) {
            return Err(ApiError::Forbidden("missing asset.update permission".into()));
        }
        if dto.ids.is_empty() {
            return Ok(0);
        }
        if let Some(r) = dto.rating
            && !(1..=5).contains(&r)
        {
            return Err(ApiError::BadRequest("rating must be between 1 and 5".into()));
        }

        let now = self.clock.now();
        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = dto.ids.iter().map(|id| id.into_inner()).collect();

        // Fetch all matching owned non-deleted rows to validate ownership & current visibility
        let rows = sqlx::query(
            "SELECT id, visibility FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_all(self.db.pool())
        .await?;

        if rows.len() != raw_ids.len() {
            return Err(ApiError::Forbidden(
                "cannot update assets not owned by caller".into(),
            ));
        }

        let mut locked_ids = Vec::new();
        let mut non_locked_ids = Vec::new();
        for row in &rows {
            let id = AssetId::from_uuid(row.get("id"));
            let vis: String = row.get("visibility");
            if vis == "locked" {
                locked_ids.push(id);
            } else {
                non_locked_ids.push(id);
            }
        }

        if !locked_ids.is_empty() && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "modifying locked assets requires an active PIN-unlocked session".into(),
            ));
        }

        // Route ALL visibility = Locked transitions strictly through immich_db::lock_assets
        let mut vault_transitioned = false;
        if let Some(target_vis) = dto.visibility {
            if target_vis == AssetVisibility::Locked {
                lock_assets(&self.db, principal, &dto.ids, now).await?;
                vault_transitioned = true;
            } else if !locked_ids.is_empty() {
                unlock_assets(&self.db, principal, &locked_ids, target_vis, now).await?;
            }
        }

        let mut tx = self.db.begin().await?;
        let mut updated_count = if vault_transitioned {
            dto.ids.len() as u64
        } else {
            0
        };

        if let Some(fav) = dto.is_favorite {
            let res = sqlx::query(
                "UPDATE assets SET is_favorite = $2 WHERE id = ANY($1) AND owner_id = $3 AND status <> 'deleted'",
            )
            .bind(&raw_ids)
            .bind(fav)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;
            updated_count = updated_count.max(res.rows_affected());
        }

        if let Some(target_vis) = dto.visibility
            && target_vis != AssetVisibility::Locked
        {
            let target_raw: Vec<Uuid> = if locked_ids.is_empty() {
                raw_ids.clone()
            } else {
                non_locked_ids.iter().map(|id| id.into_inner()).collect()
            };
            if !target_raw.is_empty() {
                let res = sqlx::query(
                    "UPDATE assets SET visibility = $2 WHERE id = ANY($1) AND owner_id = $3 AND status <> 'deleted'",
                )
                .bind(&target_raw)
                .bind(target_vis.as_str())
                .bind(owner_id)
                .execute(tx.as_conn())
                .await?;
                updated_count = updated_count.max(res.rows_affected() + locked_ids.len() as u64);
            } else {
                updated_count = updated_count.max(locked_ids.len() as u64);
            }
        }

        if let Some(dt) = dto.date_time_original {
            let res = sqlx::query(
                "UPDATE assets SET local_date_time = $2 WHERE id = ANY($1) AND owner_id = $3 AND status <> 'deleted'",
            )
            .bind(&raw_ids)
            .bind(dt)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;
            sqlx::query(
                "INSERT INTO asset_exif (asset_id, date_time_original)
                 SELECT id, $2 FROM assets WHERE id = ANY($1)
                 ON CONFLICT (asset_id) DO UPDATE SET date_time_original = EXCLUDED.date_time_original",
            )
            .bind(&raw_ids)
            .bind(dt)
            .execute(tx.as_conn())
            .await?;
            updated_count = updated_count.max(res.rows_affected());
        }

        if dto.latitude.is_some()
            || dto.longitude.is_some()
            || dto.rating.is_some()
            || dto.time_zone.is_some()
        {
            let res = sqlx::query(
                "INSERT INTO asset_exif (asset_id, latitude, longitude, rating, time_zone)
                 SELECT id, $2, $3, $4, $5 FROM assets WHERE id = ANY($1)
                 ON CONFLICT (asset_id) DO UPDATE SET
                    latitude = COALESCE($2, asset_exif.latitude),
                    longitude = COALESCE($3, asset_exif.longitude),
                    rating = COALESCE($4, asset_exif.rating),
                    time_zone = COALESCE($5, asset_exif.time_zone)",
            )
            .bind(&raw_ids)
            .bind(dto.latitude)
            .bind(dto.longitude)
            .bind(dto.rating)
            .bind(dto.time_zone.as_deref())
            .execute(tx.as_conn())
            .await?;
            updated_count = updated_count.max(res.rows_affected());
        }

        tx.commit().await?;

        if dto.visibility == Some(AssetVisibility::Locked) {
            self.events
                .publish(DomainEvent::AssetLocked {
                    asset_ids: dto.ids,
                    owner_id: principal.user_id,
                })
                .await?;
        } else {
            for id in dto.ids {
                self.events
                    .publish(DomainEvent::AssetChanged {
                        asset_id: id,
                        owner_id: principal.user_id,
                        changed_fields: vec!["bulkUpdate".to_string()],
                    })
                    .await?;
            }
        }

        Ok(updated_count)
    }

    pub async fn copy_asset(&self, principal: &Principal, req: CopyAssetDto) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot copy assets".into()));
        }
        if !principal.has_permission(Permission::AssetCopy) {
            return Err(ApiError::Forbidden("missing asset.copy permission".into()));
        }
        if req.source_id == req.target_id {
            return Err(ApiError::BadRequest(
                "source_id and target_id must differ".into(),
            ));
        }

        let now = self.clock.now();
        let owner_id = principal.user_id.into_inner();
        let src_uuid = req.source_id.into_inner();
        let dst_uuid = req.target_id.into_inner();

        let mut tx = self.db.begin().await?;

        let rows = sqlx::query(
            "SELECT id, visibility, is_favorite, stack_id
               FROM assets
              WHERE id IN ($1, $2) AND owner_id = $3 AND status <> 'deleted'
              FOR UPDATE",
        )
        .bind(src_uuid)
        .bind(dst_uuid)
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        let mut src_row = None;
        let mut dst_row = None;
        for row in rows {
            let id: Uuid = row.get("id");
            if id == src_uuid {
                src_row = Some(row);
            } else if id == dst_uuid {
                dst_row = Some(row);
            }
        }
        let src = src_row.ok_or_else(|| ApiError::NotFound("Source asset not found".into()))?;
        let dst = dst_row.ok_or_else(|| ApiError::NotFound("Target asset not found".into()))?;

        let src_vis: String = src.get("visibility");
        let dst_vis: String = dst.get("visibility");
        if (src_vis == "locked" || dst_vis == "locked") && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "copying locked assets requires an active PIN-unlocked session".into(),
            ));
        }

        if req.favorite {
            let is_fav: bool = src.get("is_favorite");
            sqlx::query("UPDATE assets SET is_favorite = $2 WHERE id = $1")
                .bind(dst_uuid)
                .bind(is_fav)
                .execute(tx.as_conn())
                .await?;
        }

        if req.metadata {
            sqlx::query(
                "INSERT INTO asset_metadata (asset_id, key, value)
                 SELECT $2, key, value FROM asset_metadata WHERE asset_id = $1
                 ON CONFLICT (asset_id, key) DO UPDATE SET value = EXCLUDED.value",
            )
            .bind(src_uuid)
            .bind(dst_uuid)
            .execute(tx.as_conn())
            .await?;

            sqlx::query(
                "INSERT INTO asset_exif (
                    asset_id, description, rating, tags, date_time_original,
                    latitude, longitude, city, state, country, time_zone
                 )
                 SELECT $2, description, rating, tags, date_time_original,
                        latitude, longitude, city, state, country, time_zone
                   FROM asset_exif WHERE asset_id = $1
                 ON CONFLICT (asset_id) DO UPDATE SET
                    description = COALESCE(NULLIF(EXCLUDED.description, ''), asset_exif.description),
                    rating = COALESCE(EXCLUDED.rating, asset_exif.rating),
                    tags = COALESCE(EXCLUDED.tags, asset_exif.tags),
                    date_time_original = COALESCE(EXCLUDED.date_time_original, asset_exif.date_time_original),
                    latitude = COALESCE(EXCLUDED.latitude, asset_exif.latitude),
                    longitude = COALESCE(EXCLUDED.longitude, asset_exif.longitude),
                    city = COALESCE(EXCLUDED.city, asset_exif.city),
                    state = COALESCE(EXCLUDED.state, asset_exif.state),
                    country = COALESCE(EXCLUDED.country, asset_exif.country),
                    time_zone = COALESCE(EXCLUDED.time_zone, asset_exif.time_zone)",
            )
            .bind(src_uuid)
            .bind(dst_uuid)
            .execute(tx.as_conn())
            .await?;

            sqlx::query(
                "INSERT INTO tag_assets (tag_id, asset_id)
                 SELECT tag_id, $2 FROM tag_assets WHERE asset_id = $1
                 ON CONFLICT DO NOTHING",
            )
            .bind(src_uuid)
            .bind(dst_uuid)
            .execute(tx.as_conn())
            .await?;
        }

        // Never leak locked target asset into albums, shared links, or stacks
        if dst_vis != "locked" {
            if req.albums {
                sqlx::query(
                    "INSERT INTO album_assets (album_id, asset_id, added_by_user_id)
                     SELECT album_id, $2, $3 FROM album_assets WHERE asset_id = $1
                     ON CONFLICT (album_id, asset_id) DO NOTHING",
                )
                .bind(src_uuid)
                .bind(dst_uuid)
                .bind(owner_id)
                .execute(tx.as_conn())
                .await?;
            }

            if req.shared_links {
                sqlx::query(
                    "INSERT INTO shared_link_assets (shared_link_id, asset_id)
                     SELECT shared_link_id, $2 FROM shared_link_assets WHERE asset_id = $1
                     ON CONFLICT (shared_link_id, asset_id) DO NOTHING",
                )
                .bind(src_uuid)
                .bind(dst_uuid)
                .execute(tx.as_conn())
                .await?;
            }

            if req.stack {
                let src_stack: Option<Uuid> = src.get("stack_id");
                let dst_stack: Option<Uuid> = dst.get("stack_id");
                if let Some(stack_id) = src_stack
                    && dst_stack.is_none()
                {
                    sqlx::query("UPDATE assets SET stack_id = $2 WHERE id = $1")
                        .bind(dst_uuid)
                        .bind(stack_id)
                        .execute(tx.as_conn())
                        .await?;
                }
            }
        }

        tx.commit().await?;

        self.events
            .publish(DomainEvent::AssetChanged {
                asset_id: req.target_id,
                owner_id: principal.user_id,
                changed_fields: vec!["copy".to_string()],
            })
            .await?;

        Ok(())
    }

    pub async fn get_statistics(
        &self,
        principal: &Principal,
        filter: AssetStatisticsFilter,
    ) -> ApiResult<AssetStatisticsDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot query user asset statistics".into(),
            ));
        }
        if !principal.has_permission(Permission::AssetStatistics) {
            return Err(ApiError::Forbidden(
                "missing asset.statistics permission".into(),
            ));
        }

        let now = self.clock.now();
        if filter.visibility == Some(AssetVisibility::Locked) && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "locked asset statistics require an active PIN-unlocked session".into(),
            ));
        }

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT
                COUNT(*) FILTER (WHERE type = 'IMAGE') AS images,
                COUNT(*) FILTER (WHERE type = 'VIDEO') AS videos,
                COUNT(*) AS total
             FROM assets
             WHERE owner_id = ",
        );
        qb.push_bind(principal.user_id.into_inner());

        match filter.is_trashed {
            Some(true) => {
                qb.push(" AND status = 'trashed'");
            }
            _ => {
                qb.push(" AND status = 'active'");
            }
        }

        match filter.visibility {
            Some(AssetVisibility::Locked) => {
                qb.push(" AND visibility = 'locked'");
            }
            Some(v) => {
                qb.push(" AND visibility = ").push_bind(v.as_str());
            }
            None => {
                qb.push(" AND visibility <> 'locked'");
            }
        }

        if let Some(fav) = filter.is_favorite {
            qb.push(" AND is_favorite = ").push_bind(fav);
        }

        let row = qb.build().fetch_one(self.db.pool()).await?;
        Ok(AssetStatisticsDto {
            images: row.get("images"),
            videos: row.get("videos"),
            total: row.get("total"),
        })
    }

    // ---------- asset_metadata CRUD ----------

    pub async fn get_all_metadata(
        &self,
        principal: &Principal,
        asset_id: AssetId,
    ) -> ApiResult<Vec<AssetMetadataDto>> {
        let now = self.clock.now();
        self.ensure_asset_readable(principal, asset_id, now).await?;

        let rows = sqlx::query(
            "SELECT key, value, updated_at
               FROM asset_metadata
              WHERE asset_id = $1
              ORDER BY key ASC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| AssetMetadataDto {
                key: r.get("key"),
                value: r.get("value"),
                updated_at: r.get("updated_at"),
            })
            .collect())
    }

    pub async fn get_metadata_by_key(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        key: &str,
    ) -> ApiResult<AssetMetadataDto> {
        let now = self.clock.now();
        self.ensure_asset_readable(principal, asset_id, now).await?;

        let row = sqlx::query(
            "SELECT key, value, updated_at
               FROM asset_metadata
              WHERE asset_id = $1 AND key = $2",
        )
        .bind(asset_id.into_inner())
        .bind(key)
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("metadata key '{key}' not found")))?;

        Ok(AssetMetadataDto {
            key: row.get("key"),
            value: row.get("value"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn upsert_metadata(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        key: &str,
        value: Value,
    ) -> ApiResult<AssetMetadataDto> {
        if key.trim().is_empty() {
            return Err(ApiError::BadRequest("metadata key cannot be empty".into()));
        }
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        let row = sqlx::query(
            "INSERT INTO asset_metadata (asset_id, key, value)
             VALUES ($1, $2, $3)
             ON CONFLICT (asset_id, key) DO UPDATE SET value = EXCLUDED.value
             RETURNING key, value, updated_at",
        )
        .bind(asset_id.into_inner())
        .bind(key)
        .bind(value)
        .fetch_one(self.db.pool())
        .await?;

        Ok(AssetMetadataDto {
            key: row.get("key"),
            value: row.get("value"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn bulk_upsert_metadata(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        items: &[AssetMetadataUpsertItem],
    ) -> ApiResult<Vec<AssetMetadataDto>> {
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        if items.is_empty() {
            return Ok(Vec::new());
        }
        for item in items {
            if item.key.trim().is_empty() {
                return Err(ApiError::BadRequest("metadata key cannot be empty".into()));
            }
        }

        let mut tx = self.db.begin().await?;
        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let row = sqlx::query(
                "INSERT INTO asset_metadata (asset_id, key, value)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (asset_id, key) DO UPDATE SET value = EXCLUDED.value
                 RETURNING key, value, updated_at",
            )
            .bind(asset_id.into_inner())
            .bind(&item.key)
            .bind(&item.value)
            .fetch_one(tx.as_conn())
            .await?;
            out.push(AssetMetadataDto {
                key: row.get("key"),
                value: row.get("value"),
                updated_at: row.get("updated_at"),
            });
        }
        tx.commit().await?;
        Ok(out)
    }

    pub async fn delete_metadata(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        key: &str,
    ) -> ApiResult<()> {
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        let res = sqlx::query("DELETE FROM asset_metadata WHERE asset_id = $1 AND key = $2")
            .bind(asset_id.into_inner())
            .bind(key)
            .execute(self.db.pool())
            .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound(format!("metadata key '{key}' not found")));
        }
        Ok(())
    }

    pub async fn bulk_delete_metadata(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        keys: &[String],
    ) -> ApiResult<u64> {
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        if keys.is_empty() {
            return Ok(0);
        }

        let res = sqlx::query(
            "DELETE FROM asset_metadata WHERE asset_id = $1 AND key = ANY($2)",
        )
        .bind(asset_id.into_inner())
        .bind(keys)
        .execute(self.db.pool())
        .await?;

        Ok(res.rows_affected())
    }

    // ---------- asset_files lookup / delete ----------

    pub async fn list_asset_files(
        &self,
        principal: &Principal,
        asset_id: AssetId,
    ) -> ApiResult<Vec<AssetFileDto>> {
        let now = self.clock.now();
        self.ensure_asset_readable(principal, asset_id, now).await?;

        let rows = sqlx::query(
            "SELECT id, asset_id, type, path, is_edited, is_progressive, is_transparent,
                    file_size_in_bytes, created_at, updated_at
               FROM asset_files
              WHERE asset_id = $1
              ORDER BY type ASC, is_edited ASC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        rows.into_iter().map(row_to_asset_file_dto).collect()
    }

    pub async fn get_asset_file(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        file_type: AssetFileType,
        is_edited: bool,
    ) -> ApiResult<Option<AssetFileDto>> {
        let now = self.clock.now();
        self.ensure_asset_readable(principal, asset_id, now).await?;

        let row = sqlx::query(
            "SELECT id, asset_id, type, path, is_edited, is_progressive, is_transparent,
                    file_size_in_bytes, created_at, updated_at
               FROM asset_files
              WHERE asset_id = $1 AND type = $2 AND is_edited = $3",
        )
        .bind(asset_id.into_inner())
        .bind(file_type.as_str())
        .bind(is_edited)
        .fetch_optional(self.db.pool())
        .await?;

        row.map(row_to_asset_file_dto).transpose()
    }

    pub async fn delete_asset_file(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        file_id: Uuid,
    ) -> ApiResult<String> {
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        let deleted_path: Option<String> = sqlx::query_scalar(
            "DELETE FROM asset_files WHERE id = $1 AND asset_id = $2 RETURNING path",
        )
        .bind(file_id)
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        deleted_path.ok_or_else(|| ApiError::NotFound("Asset file not found".into()))
    }

    pub async fn delete_asset_files_by_type(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        file_type: AssetFileType,
    ) -> ApiResult<Vec<String>> {
        let now = self.clock.now();
        self.ensure_asset_writable(principal, asset_id, now).await?;

        let paths: Vec<String> = sqlx::query_scalar(
            "DELETE FROM asset_files WHERE asset_id = $1 AND type = $2 RETURNING path",
        )
        .bind(asset_id.into_inner())
        .bind(file_type.as_str())
        .fetch_all(self.db.pool())
        .await?;

        Ok(paths)
    }

    async fn ensure_asset_readable(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        now: DateTime<Utc>,
    ) -> ApiResult<()> {
        let row = sqlx::query(
            "SELECT owner_id, status, visibility FROM assets WHERE id = $1 AND status <> 'deleted'",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

        let owner_id: Uuid = row.get("owner_id");
        let visibility: String = row.get("visibility");

        if let Some(ref link) = principal.shared_link {
            if visibility == "locked" {
                return Err(ApiError::NotFound("Asset not found".into()));
            }
            let in_link: bool = match (link.album_id, link.smart_album_id, link.memory_id) {
                (Some(aid), _, _) => {
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM album_assets WHERE album_id = $1 AND asset_id = $2)")
                        .bind(aid.into_inner())
                        .bind(asset_id.into_inner())
                        .fetch_one(self.db.pool())
                        .await?
                }
                (_, Some(said), _) => {
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM smart_album_assets WHERE smart_album_id = $1 AND asset_id = $2)")
                        .bind(said.into_inner())
                        .bind(asset_id.into_inner())
                        .fetch_one(self.db.pool())
                        .await?
                }
                (_, _, Some(mid)) => {
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM memory_assets WHERE memory_id = $1 AND asset_id = $2)")
                        .bind(mid.into_inner())
                        .bind(asset_id.into_inner())
                        .fetch_one(self.db.pool())
                        .await?
                }
                _ => {
                    sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM shared_link_assets WHERE shared_link_id = $1 AND asset_id = $2)")
                        .bind(link.id.into_inner())
                        .bind(asset_id.into_inner())
                        .fetch_one(self.db.pool())
                        .await?
                }
            };
            if !in_link {
                return Err(ApiError::NotFound("Asset not found".into()));
            }
            return Ok(());
        }

        if !principal.has_permission(Permission::AssetRead) {
            return Err(ApiError::Forbidden("missing asset.read permission".into()));
        }

        if visibility == "locked" {
            if owner_id == principal.user_id.into_inner() && principal.is_elevated(now) {
                return Ok(());
            }
            return Err(ApiError::Forbidden(
                "locked assets require an active PIN-unlocked session".into(),
            ));
        }

        if owner_id == principal.user_id.into_inner() {
            return Ok(());
        }

        if let Some(ref access) = self.access {
            if access
                .check_access(
                    principal,
                    ResourceKind::Asset,
                    Permission::AssetRead,
                    asset_id.into_inner(),
                )
                .await?
            {
                return Ok(());
            }
            return Err(ApiError::NotFound("Asset not found or no read access".into()));
        }

        // Built-in DB access fallback when AccessEvaluator is not injected
        let uid = principal.user_id.into_inner();
        let aid = asset_id.into_inner();
        let allowed: bool = sqlx::query_scalar(
            "SELECT (
                EXISTS (
                    SELECT 1 FROM album_assets aa
                    JOIN v_album_users vau ON vau.album_id = aa.album_id
                    WHERE aa.asset_id = $1 AND vau.user_id = $2
                )
                OR EXISTS (
                    SELECT 1 FROM v_partners vp
                    WHERE vp.shared_by_id = $3 AND vp.shared_with_id = $2
                )
                OR EXISTS (
                    SELECT 1 FROM resource_grants rg
                    WHERE rg.asset_id = $1
                      AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
                      AND (
                          rg.grantee_user_id = $2
                          OR EXISTS (SELECT 1 FROM user_group_members ugm WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2)
                      )
                )
                OR EXISTS (
                    SELECT 1 FROM assets a
                    JOIN resource_grants rg ON rg.library_id = a.library_id
                    WHERE a.id = $1
                      AND (rg.expires_at IS NULL OR rg.expires_at > clock_timestamp())
                      AND (
                          rg.grantee_user_id = $2
                          OR EXISTS (SELECT 1 FROM user_group_members ugm WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2)
                      )
                )
            )",
        )
        .bind(aid)
        .bind(uid)
        .bind(owner_id)
        .fetch_one(self.db.pool())
        .await?;

        if !allowed {
            return Err(ApiError::NotFound("Asset not found or no read access".into()));
        }
        Ok(())
    }

    async fn ensure_asset_writable(
        &self,
        principal: &Principal,
        asset_id: AssetId,
        now: DateTime<Utc>,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot modify assets".into()));
        }
        if !principal.has_permission(Permission::AssetUpdate) {
            return Err(ApiError::Forbidden("missing asset.update permission".into()));
        }

        let row = sqlx::query(
            "SELECT owner_id, visibility FROM assets WHERE id = $1 AND status <> 'deleted'",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

        let owner_id: Uuid = row.get("owner_id");
        if owner_id != principal.user_id.into_inner() {
            return Err(ApiError::NotFound("Asset not found or no write access".into()));
        }
        let vis: String = row.get("visibility");
        if vis == "locked" && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "locked assets require an active PIN-unlocked session".into(),
            ));
        }
        Ok(())
    }
}

#[async_trait]
impl AssetIngest for AssetService {
    async fn ingest(&self, principal: &Principal, staged: StagedUpload) -> ApiResult<IngestOutcome> {
        if let Some(ref link) = principal.shared_link {
            if !link.allow_upload {
                return Err(ApiError::Forbidden("shared link does not allow uploads".into()));
            }
        } else if !principal.has_permission(Permission::AssetUpload) {
            return Err(ApiError::Forbidden("missing asset.upload permission".into()));
        }

        if staged.file_size_in_bytes < 0 {
            return Err(ApiError::BadRequest("file_size_in_bytes cannot be negative".into()));
        }
        if staged.checksum_sha1.is_empty() {
            return Err(ApiError::BadRequest("checksum_sha1 is required".into()));
        }

        let owner_id = principal.user_id.into_inner();
        let lib_uuid = staged.library_id.map(|l| l.into_inner());
        let is_external = staged.library_id.is_some();

        let mut tx = self.db.begin().await?;

        // Lock user row to serialize quota checks & SHA-1 dedup per user cleanly
        let user_row = sqlx::query(
            "SELECT quota_size_in_bytes, quota_usage_in_bytes, status
               FROM users
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(owner_id)
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound("User not found".into()))?;

        let user_status: String = user_row.get("status");
        if user_status != "active" {
            return Err(ApiError::Forbidden("user account is not active".into()));
        }

        // Per-user / per-library SHA-1 dedup
        let existing: Option<Uuid> = sqlx::query_scalar(
            "SELECT id
               FROM assets
              WHERE owner_id = $1
                AND checksum_sha1 = $2
                AND library_id IS NOT DISTINCT FROM $3
                AND status <> 'deleted'",
        )
        .bind(owner_id)
        .bind(&staged.checksum_sha1)
        .bind(lib_uuid)
        .fetch_optional(tx.as_conn())
        .await?;

        if let Some(existing_id) = existing {
            return Ok(IngestOutcome {
                id: AssetId::from_uuid(existing_id),
                status: "duplicate".into(),
            });
        }

        // Enforce user quota
        let quota_limit: Option<i64> = user_row.get("quota_size_in_bytes");
        let quota_used: i64 = user_row.get("quota_usage_in_bytes");
        if let Some(limit) = quota_limit {
            let next_used = quota_used.saturating_add(staged.file_size_in_bytes);
            if next_used > limit {
                return Err(ApiError::PayloadTooLarge(format!(
                    "User storage quota exceeded ({next_used} > {limit} bytes)"
                )));
            }
        }

        let asset_id = AssetId::new();
        let checksum_sha256_opt = if staged.checksum_sha256.is_empty() {
            None
        } else {
            Some(staged.checksum_sha256.as_slice())
        };

        let original_path_val: &str = if is_external && staged.device_asset_id.starts_with('/') {
            staged.device_asset_id.as_str()
        } else {
            staged.storage_key.as_str()
        };

        sqlx::query(
            "INSERT INTO assets (
                id, owner_id, library_id, type, status, visibility,
                original_path, original_file_name, device_asset_id, device_id,
                checksum_sha1, checksum_sha256, file_size_in_bytes,
                is_favorite, is_external, duration_ms, live_photo_video_id,
                file_created_at, file_modified_at, local_date_time
             ) VALUES (
                $1, $2, $3, $4, 'active', 'timeline',
                $5, $6, $7, $8,
                $9, $10, $11,
                $12, $13, $14, $15,
                $16, $17, $16
             )",
        )
        .bind(asset_id.into_inner())
        .bind(owner_id)
        .bind(lib_uuid)
        .bind(staged.asset_type.as_str())
        .bind(original_path_val)
        .bind(&staged.original_file_name)
        .bind(&staged.device_asset_id)
        .bind(&staged.device_id)
        .bind(&staged.checksum_sha1)
        .bind(checksum_sha256_opt)
        .bind(staged.file_size_in_bytes)
        .bind(staged.is_favorite)
        .bind(is_external)
        .bind(staged.duration_ms)
        .bind(staged.live_photo_video_id.map(|v| v.into_inner()))
        .bind(staged.file_created_at)
        .bind(staged.file_modified_at)
        .execute(tx.as_conn())
        .await?;

        sqlx::query(
            "INSERT INTO asset_exif (asset_id, file_size_in_bytes, date_time_original)
             VALUES ($1, $2, $3)",
        )
        .bind(asset_id.into_inner())
        .bind(staged.file_size_in_bytes)
        .bind(staged.file_created_at)
        .execute(tx.as_conn())
        .await?;

        sqlx::query("UPDATE users SET quota_usage_in_bytes = quota_usage_in_bytes + $2 WHERE id = $1")
            .bind(owner_id)
            .bind(staged.file_size_in_bytes)
            .execute(tx.as_conn())
            .await?;

        let mut jobs_to_enqueue = vec![
            Job::ExtractMetadata {
                asset_id,
                force: false,
            },
            Job::GenerateThumbnails {
                asset_id,
                force: false,
            },
            Job::DetectFaces {
                asset_id,
                force: false,
            },
            Job::SmartSearchEmbed {
                asset_id,
                space_id: None,
                force: false,
            },
            Job::OcrExtract {
                asset_id,
                force: false,
            },
            Job::WorkflowAssetTrigger {
                asset_id,
                owner_id: principal.user_id,
                trigger: "AssetUpload".to_string(),
            },
        ];

        if staged.asset_type == AssetType::Video {
            jobs_to_enqueue.push(Job::EncodeVideo {
                asset_id,
                force: false,
            });
        }

        let mut queues_to_notify = HashSet::new();
        for job in &jobs_to_enqueue {
            self.jobs.enqueue(&mut tx, job, 0, None).await?;
            queues_to_notify.insert(job.queue().as_str());
        }

        tx.commit().await?;

        for q in queues_to_notify {
            self.jobs.notify_coalesced(q).await;
        }

        self.events
            .publish(DomainEvent::AssetUploaded {
                asset_id,
                owner_id: principal.user_id,
            })
            .await?;

        Ok(IngestOutcome {
            id: asset_id,
            status: "created".into(),
        })
    }
}

pub(crate) async fn fetch_asset_dto(
    conn: &sqlx::PgPool,
    asset_id: AssetId,
) -> ApiResult<Option<AssetResponseDto>> {
    let row = sqlx::query(
        "SELECT a.id, a.owner_id, a.library_id, a.stack_id, a.duplicate_id,
                a.live_photo_video_id, a.type, a.status, a.visibility,
                a.original_path, a.original_file_name, a.device_asset_id, a.device_id,
                a.checksum_sha1, a.is_favorite, a.is_offline, a.is_edited,
                a.thumbhash, a.duration_ms, a.width, a.height,
                a.file_created_at, a.file_modified_at, a.local_date_time,
                a.created_at, a.updated_at,
                e.asset_id AS exif_asset_id, e.make, e.model, e.lens_model,
                e.exif_image_width, e.exif_image_height, e.file_size_in_bytes AS exif_file_size,
                e.orientation, e.date_time_original, e.modify_date,
                e.f_number, e.focal_length, e.iso, e.exposure_time,
                e.latitude, e.longitude, e.city, e.state, e.country,
                e.description, e.rating, e.time_zone
           FROM assets a
           LEFT JOIN asset_exif e ON e.asset_id = a.id
          WHERE a.id = $1 AND a.status <> 'deleted'",
    )
    .bind(asset_id.into_inner())
    .fetch_optional(conn)
    .await?;

    Ok(row.map(|r| row_to_asset_dto(&r)))
}

pub(crate) async fn fetch_assets_dtos_ordered(
    conn: &sqlx::PgPool,
    asset_ids: &[Uuid],
) -> ApiResult<Vec<AssetResponseDto>> {
    if asset_ids.is_empty() {
        return Ok(Vec::new());
    }
    let rows = sqlx::query(
        "SELECT a.id, a.owner_id, a.library_id, a.stack_id, a.duplicate_id,
                a.live_photo_video_id, a.type, a.status, a.visibility,
                a.original_path, a.original_file_name, a.device_asset_id, a.device_id,
                a.checksum_sha1, a.is_favorite, a.is_offline, a.is_edited,
                a.thumbhash, a.duration_ms, a.width, a.height,
                a.file_created_at, a.file_modified_at, a.local_date_time,
                a.created_at, a.updated_at,
                e.asset_id AS exif_asset_id, e.make, e.model, e.lens_model,
                e.exif_image_width, e.exif_image_height, e.file_size_in_bytes AS exif_file_size,
                e.orientation, e.date_time_original, e.modify_date,
                e.f_number, e.focal_length, e.iso, e.exposure_time,
                e.latitude, e.longitude, e.city, e.state, e.country,
                e.description, e.rating, e.time_zone
           FROM assets a
           LEFT JOIN asset_exif e ON e.asset_id = a.id
          WHERE a.id = ANY($1) AND a.status <> 'deleted'",
    )
    .bind(asset_ids)
    .fetch_all(conn)
    .await?;

    let mut map: HashMap<Uuid, AssetResponseDto> = rows
        .iter()
        .map(|r| {
            let dto = row_to_asset_dto(r);
            (dto.id.into_inner(), dto)
        })
        .collect();

    Ok(asset_ids.iter().filter_map(|id| map.remove(id)).collect())
}

pub(crate) fn row_to_asset_dto(r: &sqlx::postgres::PgRow) -> AssetResponseDto {
    let type_str: String = r.get("type");
    let status_str: String = r.get("status");
    let vis_str: String = r.get("visibility");
    let checksum_bytes: Vec<u8> = r.get("checksum_sha1");
    let thumbhash_bytes: Option<Vec<u8>> = r.get("thumbhash");
    let duration_ms: Option<i32> = r.get("duration_ms");
    let exif_asset_id: Option<Uuid> = r.get("exif_asset_id");

    let exif_info = exif_asset_id.map(|_| AssetExifDto {
        make: r.get("make"),
        model: r.get("model"),
        lens_model: r.get("lens_model"),
        exif_image_width: r.get("exif_image_width"),
        exif_image_height: r.get("exif_image_height"),
        file_size_in_byte: r.get("exif_file_size"),
        orientation: r.get("orientation"),
        date_time_original: r.get("date_time_original"),
        modify_date: r.get("modify_date"),
        f_number: r.get("f_number"),
        focal_length: r.get("focal_length"),
        iso: r.get("iso"),
        exposure_time: r.get("exposure_time"),
        latitude: r.get("latitude"),
        longitude: r.get("longitude"),
        city: r.get("city"),
        state: r.get("state"),
        country: r.get("country"),
        description: r.get::<Option<String>, _>("description").unwrap_or_default(),
        rating: r.get("rating"),
        time_zone: r.get("time_zone"),
    });

    AssetResponseDto {
        id: AssetId::from_uuid(r.get("id")),
        owner_id: UserId::from_uuid(r.get("owner_id")),
        library_id: r.get::<Option<Uuid>, _>("library_id").map(LibraryId::from_uuid),
        stack_id: r.get::<Option<Uuid>, _>("stack_id").map(immich_core::StackId::from_uuid),
        duplicate_id: r.get("duplicate_id"),
        live_photo_video_id: r
            .get::<Option<Uuid>, _>("live_photo_video_id")
            .map(AssetId::from_uuid),
        asset_type: AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other),
        status: parse_status(&status_str),
        visibility: parse_visibility(&vis_str),
        original_path: r.get("original_path"),
        original_file_name: r.get("original_file_name"),
        device_asset_id: r.get("device_asset_id"),
        device_id: r.get("device_id"),
        checksum: hex::encode(checksum_bytes),
        is_favorite: r.get("is_favorite"),
        is_offline: r.get("is_offline"),
        is_trashed: status_str == "trashed",
        is_edited: r.get("is_edited"),
        thumbhash: thumbhash_bytes.map(hex::encode),
        duration: format_duration_ms(duration_ms),
        width: r.get("width"),
        height: r.get("height"),
        file_created_at: r.get("file_created_at"),
        file_modified_at: r.get("file_modified_at"),
        local_date_time: r.get("local_date_time"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
        exif_info,
    }
}

pub(crate) fn parse_status(s: &str) -> AssetStatus {
    match s {
        "partial" => AssetStatus::Partial,
        "active" => AssetStatus::Active,
        "trashed" => AssetStatus::Trashed,
        _ => AssetStatus::Deleted,
    }
}

pub(crate) fn parse_visibility(s: &str) -> AssetVisibility {
    match s {
        "archive" => AssetVisibility::Archive,
        "hidden" => AssetVisibility::Hidden,
        "locked" => AssetVisibility::Locked,
        _ => AssetVisibility::Timeline,
    }
}

fn row_to_asset_file_dto(r: sqlx::postgres::PgRow) -> ApiResult<AssetFileDto> {
    let type_str: String = r.get("type");
    let file_type = match type_str.as_str() {
        "fullsize" => AssetFileType::Fullsize,
        "preview" => AssetFileType::Preview,
        "thumbnail" => AssetFileType::Thumbnail,
        "sidecar" => AssetFileType::Sidecar,
        "encoded_video" => AssetFileType::EncodedVideo,
        other => {
            return Err(ApiError::Internal(format!(
                "unknown asset_files.type: {other}"
            )))
        }
    };
    Ok(AssetFileDto {
        id: r.get("id"),
        asset_id: AssetId::from_uuid(r.get("asset_id")),
        file_type,
        path: r.get("path"),
        is_edited: r.get("is_edited"),
        is_progressive: r.get("is_progressive"),
        is_transparent: r.get("is_transparent"),
        file_size_in_bytes: r.get("file_size_in_bytes"),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    })
}

pub fn decode_sha1_checksum(raw: &str) -> ApiResult<Vec<u8>> {
    let trimmed = raw.trim();
    if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return hex::decode(trimmed)
            .map_err(|e| ApiError::BadRequest(format!("invalid hex checksum: {e}")));
    }
    decode_base64_std(trimmed)
        .filter(|b| b.len() == 20)
        .ok_or_else(|| {
            ApiError::BadRequest("checksum must be 40-char hex or 20-byte base64 SHA-1".into())
        })
}

fn decode_base64_std(input: &str) -> Option<Vec<u8>> {
    let bytes = input.as_bytes();
    if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
        return None;
    }
    let mut out = Vec::with_capacity((bytes.len() / 4) * 3);
    let (chunks, _) = bytes.as_chunks::<4>();
    for chunk in chunks {
        let mut vals = [0u8; 4];
        let mut pad = 0usize;
        for (i, &b) in chunk.iter().enumerate() {
            if b == b'=' {
                if i < 2 {
                    return None;
                }
                pad += 1;
                vals[i] = 0;
            } else if pad > 0 {
                return None;
            } else {
                vals[i] = match b {
                    b'A'..=b'Z' => b - b'A',
                    b'a'..=b'z' => b - b'a' + 26,
                    b'0'..=b'9' => b - b'0' + 52,
                    b'+' => 62,
                    b'/' => 63,
                    _ => return None,
                };
            }
        }
        out.push((vals[0] << 2) | (vals[1] >> 4));
        if pad < 2 {
            out.push((vals[1] << 4) | (vals[2] >> 2));
        }
        if pad == 0 {
            out.push((vals[2] << 6) | vals[3]);
        }
    }
    Some(out)
}
