use crate::asset_service::{parse_visibility, row_to_asset_dto};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Utc};
use immich_core::dtos::{format_duration_ms, AssetResponseDto};
use immich_core::{
    AlbumId, ApiError, ApiResult, AssetId, AssetOrder, AssetType, AssetVisibility, Clock,
    Permission, PersonGroupId, Principal, SystemClock, TagId, UserId,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketsQuery {
    pub album_id: Option<AlbumId>,
    pub person_id: Option<PersonGroupId>,
    pub tag_id: Option<TagId>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub with_partners: Option<bool>,
    pub with_stacked: Option<bool>,
    pub order: Option<AssetOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketQuery {
    pub time_bucket: String,
    #[serde(flatten)]
    pub filters: TimeBucketsQuery,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketDto {
    pub time_bucket: String,
    pub count: i64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimeBucketColumnarDto {
    pub id: Vec<AssetId>,
    pub city: Vec<Option<String>>,
    pub country: Vec<Option<String>>,
    pub duration: Vec<Option<String>>,
    pub file_created_at: Vec<DateTime<Utc>>,
    pub is_favorite: Vec<bool>,
    pub is_image: Vec<bool>,
    pub is_trashed: Vec<bool>,
    pub live_photo_video_id: Vec<Option<AssetId>>,
    pub local_offset_hours: Vec<i32>,
    pub owner_id: Vec<UserId>,
    pub projection_type: Vec<Option<String>>,
    pub ratio: Vec<f64>,
    pub stack: Vec<Option<Vec<AssetId>>>,
    pub thumbhash: Vec<Option<String>>,
    pub visibility: Vec<AssetVisibility>,
}

#[derive(Clone)]
pub struct TimelineService {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl TimelineService {
    pub fn new(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    pub fn with_system_clock(db: Db) -> Self {
        Self::new(db, Arc::new(SystemClock))
    }

    pub async fn get_time_buckets(
        &self,
        principal: &Principal,
        query: TimeBucketsQuery,
    ) -> ApiResult<Vec<TimeBucketDto>> {
        let now = self.clock.now();
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT (date_trunc('MONTH', a.local_date_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') AS bucket_month,
                    COUNT(*)::bigint AS cnt
               FROM assets a
              WHERE ",
        );

        self.push_timeline_where(principal, &query, now, &mut qb)
            .await?;

        let dir = match query.order.unwrap_or(AssetOrder::Desc) {
            AssetOrder::Asc => "ASC",
            AssetOrder::Desc => "DESC",
        };
        qb.push(" GROUP BY bucket_month ORDER BY bucket_month ")
            .push(dir);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        Ok(rows
            .into_iter()
            .map(|r| {
                let dt: DateTime<Utc> = r.get("bucket_month");
                TimeBucketDto {
                    time_bucket: dt.format("%Y-%m-%dT00:00:00.000Z").to_string(),
                    count: r.get("cnt"),
                }
            })
            .collect())
    }

    pub async fn get_time_bucket(
        &self,
        principal: &Principal,
        query: TimeBucketQuery,
    ) -> ApiResult<TimeBucketColumnarDto> {
        let now = self.clock.now();
        let bucket_start = parse_time_bucket(&query.time_bucket)?;

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT a.id, a.owner_id, a.type, a.status, a.visibility, a.is_favorite,
                    a.live_photo_video_id, a.duration_ms, a.width, a.height, a.thumbhash,
                    a.stack_id, a.file_created_at, a.local_date_time,
                    e.city, e.country, e.projection_type
               FROM assets a
               LEFT JOIN asset_exif e ON e.asset_id = a.id
              WHERE ",
        );

        self.push_timeline_where(principal, &query.filters, now, &mut qb)
            .await?;

        qb.push(" AND (date_trunc('MONTH', a.local_date_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') = ")
            .push_bind(bucket_start);

        let dir = match query.filters.order.unwrap_or(AssetOrder::Desc) {
            AssetOrder::Asc => "ASC",
            AssetOrder::Desc => "DESC",
        };
        qb.push(" ORDER BY a.local_date_time ")
            .push(dir)
            .push(", a.id ")
            .push(dir);

        let rows = qb.build().fetch_all(self.db.pool()).await?;

        let show_exif = principal.show_exif();
        let mut stack_ids: Vec<Uuid> = Vec::new();
        for r in &rows {
            if let Some(sid) = r.get::<Option<Uuid>, _>("stack_id") {
                stack_ids.push(sid);
            }
        }

        let mut stack_members: HashMap<Uuid, Vec<AssetId>> = HashMap::new();
        if !stack_ids.is_empty() {
            let member_rows = sqlx::query(
                "SELECT a.stack_id, a.id
                   FROM assets a
                   JOIN stacks s ON s.id = a.stack_id
                  WHERE a.stack_id = ANY($1)
                    AND a.status <> 'deleted'
                    AND a.visibility <> 'locked'
                  ORDER BY (a.id = s.primary_asset_id) DESC, a.local_date_time ASC, a.id ASC",
            )
            .bind(&stack_ids)
            .fetch_all(self.db.pool())
            .await?;

            for mr in member_rows {
                let sid: Uuid = mr.get("stack_id");
                let aid = AssetId::from_uuid(mr.get("id"));
                stack_members.entry(sid).or_default().push(aid);
            }
        }

        let mut out = TimeBucketColumnarDto::default();
        for r in rows {
            let asset_id = AssetId::from_uuid(r.get("id"));
            let type_str: String = r.get("type");
            let status_str: String = r.get("status");
            let vis_str: String = r.get("visibility");
            let duration_ms: Option<i32> = r.get("duration_ms");
            let width: Option<i32> = r.get("width");
            let height: Option<i32> = r.get("height");
            let thumbhash: Option<Vec<u8>> = r.get("thumbhash");
            let stack_id: Option<Uuid> = r.get("stack_id");

            let ratio = match (width, height) {
                (Some(w), Some(h)) if h > 0 && w > 0 => (w as f64) / (h as f64),
                _ => 1.0,
            };

            out.id.push(asset_id);
            out.city.push(if show_exif { r.get("city") } else { None });
            out.country.push(if show_exif { r.get("country") } else { None });
            out.duration.push(if type_str == AssetType::Video.as_str() {
                Some(format_duration_ms(duration_ms))
            } else {
                None
            });
            out.file_created_at.push(r.get("file_created_at"));
            out.is_favorite.push(r.get("is_favorite"));
            out.is_image.push(type_str == AssetType::Image.as_str());
            out.is_trashed.push(status_str == "trashed");
            out.live_photo_video_id.push(
                r.get::<Option<Uuid>, _>("live_photo_video_id")
                    .map(AssetId::from_uuid),
            );
            out.local_offset_hours.push(0);
            out.owner_id.push(UserId::from_uuid(r.get("owner_id")));
            out.projection_type
                .push(if show_exif { r.get("projection_type") } else { None });
            out.ratio.push(ratio);
            out.stack.push(stack_id.and_then(|sid| stack_members.get(&sid).cloned()));
            out.thumbhash.push(thumbhash.map(hex::encode));
            out.visibility.push(parse_visibility(&vis_str));
        }

        Ok(out)
    }

    pub async fn get_time_bucket_assets(
        &self,
        principal: &Principal,
        query: TimeBucketQuery,
    ) -> ApiResult<Vec<AssetResponseDto>> {
        let now = self.clock.now();
        let bucket_start = parse_time_bucket(&query.time_bucket)?;

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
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
              WHERE ",
        );

        self.push_timeline_where(principal, &query.filters, now, &mut qb)
            .await?;

        qb.push(" AND (date_trunc('MONTH', a.local_date_time AT TIME ZONE 'UTC') AT TIME ZONE 'UTC') = ")
            .push_bind(bucket_start);

        let dir = match query.filters.order.unwrap_or(AssetOrder::Desc) {
            AssetOrder::Asc => "ASC",
            AssetOrder::Desc => "DESC",
        };
        qb.push(" ORDER BY a.local_date_time ")
            .push(dir)
            .push(", a.id ")
            .push(dir);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        let show_exif = principal.show_exif();
        Ok(rows
            .iter()
            .map(|r| {
                let mut dto = row_to_asset_dto(r);
                if !show_exif {
                    dto.exif_info = None;
                }
                dto
            })
            .collect())
    }

    async fn push_timeline_where(
        &self,
        principal: &Principal,
        query: &TimeBucketsQuery,
        now: DateTime<Utc>,
        qb: &mut QueryBuilder<Postgres>,
    ) -> ApiResult<()> {
        if query.visibility == Some(AssetVisibility::Locked) && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "locked timeline requires an active PIN-unlocked session".into(),
            ));
        }

        // Shared-link confinement
        if let Some(ref link) = principal.shared_link {
            if query.visibility == Some(AssetVisibility::Locked) {
                return Err(ApiError::Forbidden(
                    "shared links cannot access locked assets".into(),
                ));
            }
            if query.is_trashed == Some(true) {
                return Err(ApiError::Forbidden(
                    "shared links cannot access trashed assets".into(),
                ));
            }

            qb.push("a.status = 'active' AND a.visibility <> 'locked'");
            if let Some(req_album) = query.album_id
                && link.album_id != Some(req_album)
            {
                return Err(ApiError::NotFound(
                    "Not found or no album.read access".into(),
                ));
            }
            match (link.album_id, link.smart_album_id, link.memory_id) {
                (Some(aid), _, _) => {
                    qb.push(" AND EXISTS (SELECT 1 FROM album_assets aa WHERE aa.album_id = ")
                        .push_bind(aid.into_inner())
                        .push(" AND aa.asset_id = a.id)");
                }
                (_, Some(said), _) => {
                    qb.push(" AND EXISTS (SELECT 1 FROM smart_album_assets saa WHERE saa.smart_album_id = ")
                        .push_bind(said.into_inner())
                        .push(" AND saa.asset_id = a.id)");
                }
                (_, _, Some(mid)) => {
                    qb.push(" AND EXISTS (SELECT 1 FROM memory_assets ma WHERE ma.memory_id = ")
                        .push_bind(mid.into_inner())
                        .push(" AND ma.asset_id = a.id)");
                }
                _ => {
                    qb.push(" AND EXISTS (SELECT 1 FROM shared_link_assets sla WHERE sla.shared_link_id = ")
                        .push_bind(link.id.into_inner())
                        .push(" AND sla.asset_id = a.id)");
                }
            }
            push_common_filters(query, qb);
            return Ok(());
        }

        if !principal.has_permission(Permission::TimelineRead) {
            return Err(ApiError::Forbidden(
                "missing timeline.read permission".into(),
            ));
        }

        let user_id = principal.user_id.into_inner();
        let cluster_group_id = principal.cluster_group_id.into_inner();

        // Status filter
        if query.is_trashed == Some(true) {
            qb.push("a.status = 'trashed'");
        } else {
            qb.push("a.status = 'active'");
        }

        // Strict locked-vault isolation
        if query.visibility == Some(AssetVisibility::Locked) {
            qb.push(" AND a.visibility = 'locked' AND a.owner_id = ")
                .push_bind(user_id);
        } else {
            qb.push(" AND a.visibility <> 'locked'");
            if let Some(vis) = query.visibility {
                qb.push(" AND a.visibility = ").push_bind(vis.as_str());
            } else if query.is_trashed != Some(true)
                && query.album_id.is_none()
                && query.person_id.is_none()
                && query.tag_id.is_none()
            {
                qb.push(" AND a.visibility = 'timeline'");
            }
        }

        // Access-check & apply albumId / personId / tagId
        if let Some(album_id) = query.album_id {
            let has_album: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM v_album_users WHERE user_id = $1 AND album_id = $2)",
            )
            .bind(user_id)
            .bind(album_id.into_inner())
            .fetch_one(self.db.pool())
            .await?;
            if !has_album {
                return Err(ApiError::NotFound(
                    "Not found or no album.read access".into(),
                ));
            }
            qb.push(" AND EXISTS (SELECT 1 FROM album_assets aa WHERE aa.album_id = ")
                .push_bind(album_id.into_inner())
                .push(" AND aa.asset_id = a.id)");
        } else if query.visibility != Some(AssetVisibility::Locked) {
            // Owner + optional partners
            if query.with_partners == Some(true) && query.is_trashed != Some(true) {
                let mut owners: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT shared_by_id FROM v_partners WHERE shared_with_id = $1 AND in_timeline = true",
                )
                .bind(user_id)
                .fetch_all(self.db.pool())
                .await?;
                owners.push(user_id);
                qb.push(" AND a.owner_id = ANY(").push_bind(owners).push(")");
            } else {
                qb.push(" AND a.owner_id = ").push_bind(user_id);
            }
        }

        if let Some(person_id) = query.person_id {
            let has_person: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
            )
            .bind(person_id.into_inner())
            .bind(cluster_group_id)
            .fetch_one(self.db.pool())
            .await?;
            if !has_person {
                return Err(ApiError::NotFound(
                    "Not found or no person.read access".into(),
                ));
            }
            qb.push(" AND EXISTS (SELECT 1 FROM asset_faces afc WHERE afc.asset_id = a.id AND afc.deleted_at IS NULL AND afc.is_visible = true AND afc.person_group_id = ")
                .push_bind(person_id.into_inner())
                .push(")");
        }

        if let Some(tag_id) = query.tag_id {
            let has_tag: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM tags WHERE id = $1 AND user_id = $2)",
            )
            .bind(tag_id.into_inner())
            .bind(user_id)
            .fetch_one(self.db.pool())
            .await?;
            if !has_tag {
                return Err(ApiError::NotFound("Not found or no tag.read access".into()));
            }
            qb.push(" AND EXISTS (SELECT 1 FROM tag_assets ta JOIN tag_closure tc ON tc.descendant_id = ta.tag_id WHERE ta.asset_id = a.id AND tc.ancestor_id = ")
                .push_bind(tag_id.into_inner())
                .push(")");
        }

        push_common_filters(query, qb);
        Ok(())
    }
}

fn push_common_filters(query: &TimeBucketsQuery, qb: &mut QueryBuilder<Postgres>) {
    if let Some(fav) = query.is_favorite {
        qb.push(" AND a.is_favorite = ").push_bind(fav);
    }
    if query.with_stacked != Some(true) {
        qb.push(
            " AND (a.stack_id IS NULL OR EXISTS (SELECT 1 FROM stacks s WHERE s.id = a.stack_id AND s.primary_asset_id = a.id))",
        );
    }
}

fn parse_time_bucket(raw: &str) -> ApiResult<DateTime<Utc>> {
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        let utc = dt.with_timezone(&Utc);
        let month_start = Utc
            .with_ymd_and_hms(utc.year(), utc.month(), 1, 0, 0, 0)
            .single()
            .ok_or_else(|| ApiError::BadRequest("invalid timeBucket month".into()))?;
        return Ok(month_start);
    }
    if let Ok(d) = NaiveDate::parse_from_str(raw, "%Y-%m-%d") {
        let month_start = Utc
            .with_ymd_and_hms(d.year(), d.month(), 1, 0, 0, 0)
            .single()
            .ok_or_else(|| ApiError::BadRequest("invalid timeBucket date".into()))?;
        return Ok(month_start);
    }
    Err(ApiError::BadRequest(format!(
        "invalid timeBucket format: {raw}"
    )))
}

#[derive(Clone)]
pub struct FolderViewService {
    db: Db,
}

impl FolderViewService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub async fn get_unique_original_paths(&self, principal: &Principal) -> ApiResult<Vec<String>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot access folder view".into(),
            ));
        }
        if !principal.has_permission(Permission::FolderRead) {
            return Err(ApiError::Forbidden("missing folder.read permission".into()));
        }

        let paths: Vec<String> = sqlx::query_scalar(
            "SELECT DISTINCT original_path
               FROM assets
              WHERE owner_id = $1
                AND status = 'active'
                AND visibility <> 'locked'",
        )
        .bind(principal.user_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let mut folders = BTreeSet::new();
        for p in paths {
            folders.insert(parent_folder_of(&p));
        }
        Ok(folders.into_iter().collect())
    }

    pub async fn get_assets_by_original_path(
        &self,
        principal: &Principal,
        folder_path: &str,
    ) -> ApiResult<Vec<AssetResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot access folder view".into(),
            ));
        }
        if !principal.has_permission(Permission::FolderRead) {
            return Err(ApiError::Forbidden("missing folder.read permission".into()));
        }

        let norm = normalize_folder_path(folder_path);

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
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.visibility <> 'locked'
              ORDER BY a.local_date_time DESC, a.id DESC",
        )
        .bind(principal.user_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .iter()
            .filter(|r| {
                let orig: &str = r.get("original_path");
                parent_folder_of(orig) == norm
            })
            .map(row_to_asset_dto)
            .collect())
    }
}

fn normalize_folder_path(raw: &str) -> String {
    if raw == "/" {
        return "/".to_string();
    }
    raw.trim_end_matches('/').to_string()
}

fn parent_folder_of(file_path: &str) -> String {
    match Path::new(file_path).parent() {
        Some(p) => {
            let s = p.to_string_lossy();
            if s.is_empty() {
                String::new()
            } else {
                normalize_folder_path(&s)
            }
        }
        None => String::new(),
    }
}
