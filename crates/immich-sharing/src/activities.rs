use crate::access::UnifiedAccessEvaluator;
use crate::albums::user_dto_from_row;
use chrono::{DateTime, Utc};
use immich_core::{
    AccessEvaluator, ActivityId, AlbumId, ApiError, ApiResult, AssetId, Clock, MemoryId,
    Permission, Principal, ResourceKind, SmartAlbumId, UserResponseDto,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityKind {
    Comment,
    Like,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ActivityLevel {
    Album,
    Asset,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityTarget {
    Album(AlbumId),
    SmartAlbum(SmartAlbumId),
    Memory(MemoryId),
}

impl ActivityTarget {
    fn resource_kind_and_id(&self) -> (ResourceKind, Uuid) {
        match self {
            Self::Album(id) => (ResourceKind::Album, id.into_inner()),
            Self::SmartAlbum(id) => (ResourceKind::SmartAlbum, id.into_inner()),
            Self::Memory(id) => (ResourceKind::Memory, id.into_inner()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateActivityRequest {
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
    #[serde(rename = "type")]
    pub kind: ActivityKind,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityResponseDto {
    pub id: ActivityId,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
    pub comment: Option<String>,
    #[serde(rename = "type")]
    pub kind: ActivityKind,
    pub user: UserResponseDto,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ActivityStatisticsDto {
    pub comments: i64,
    pub likes: i64,
}

#[derive(Clone)]
pub struct ActivityService {
    db: Db,
    access: UnifiedAccessEvaluator,
}

impl ActivityService {
    pub fn new(db: Db) -> Self {
        Self {
            access: UnifiedAccessEvaluator::new(db.clone()),
            db,
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self {
            access: UnifiedAccessEvaluator::with_clock(db.clone(), clock),
            db,
        }
    }

    pub async fn create_activity(
        &self,
        principal: &Principal,
        req: CreateActivityRequest,
    ) -> ApiResult<ActivityResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot create activities".into(),
            ));
        }

        let target = match (req.album_id, req.smart_album_id, req.memory_id) {
            (Some(a), None, None) => ActivityTarget::Album(a),
            (None, Some(sa), None) => ActivityTarget::SmartAlbum(sa),
            (None, None, Some(m)) => ActivityTarget::Memory(m),
            _ => {
                return Err(ApiError::BadRequest(
                    "exactly one of albumId, smartAlbumId, or memoryId must be provided".into(),
                ));
            }
        };

        let (kind, target_id) = target.resource_kind_and_id();
        let can_read = self
            .access
            .check_access(principal, kind, Permission::ActivityRead, target_id)
            .await?;
        let can_comment = self
            .access
            .check_access(principal, kind, Permission::ActivityCreate, target_id)
            .await?;

        if !can_read || !can_comment {
            return Err(ApiError::Forbidden(
                "no permission to post activity on this resource".into(),
            ));
        }

        // Validate like vs comment payload
        let (is_liked, comment_val): (bool, Option<String>) = match req.kind {
            ActivityKind::Like => {
                if req.comment.as_deref().is_some_and(|c| !c.trim().is_empty()) {
                    return Err(ApiError::BadRequest(
                        "like activities cannot contain a comment".into(),
                    ));
                }
                (true, None)
            }
            ActivityKind::Comment => {
                let text = req
                    .comment
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| ApiError::BadRequest("comment text cannot be empty".into()))?;
                (false, Some(text.to_string()))
            }
        };

        // Verify is_activity_enabled and asset membership
        match target {
            ActivityTarget::Album(aid) => {
                let enabled: Option<bool> = sqlx::query_scalar(
                    "SELECT is_activity_enabled FROM albums WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(aid.into_inner())
                .fetch_optional(self.db.pool())
                .await?;
                match enabled {
                    Some(true) => {}
                    Some(false) => {
                        return Err(ApiError::BadRequest(
                            "activities are disabled for this album".into(),
                        ));
                    }
                    None => return Err(ApiError::NotFound("album not found".into())),
                }
            }
            ActivityTarget::SmartAlbum(said) => {
                let row = sqlx::query(
                    "SELECT is_activity_enabled, evaluation_mode FROM smart_albums WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(said.into_inner())
                .fetch_optional(self.db.pool())
                .await?;
                let Some(r) = row else {
                    return Err(ApiError::NotFound("smart album not found".into()));
                };
                if !r.get::<bool, _>("is_activity_enabled") {
                    return Err(ApiError::BadRequest(
                        "activities are disabled for this smart album".into(),
                    ));
                }
                if r.get::<String, _>("evaluation_mode") != "materialized" {
                    return Err(ApiError::BadRequest(
                        "activities are only supported on materialized smart albums".into(),
                    ));
                }
                if let Some(asset_id) = req.asset_id {
                    let exists: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM smart_album_assets WHERE smart_album_id = $1 AND asset_id = $2)",
                    )
                    .bind(said.into_inner())
                    .bind(asset_id.into_inner())
                    .fetch_one(self.db.pool())
                    .await?;
                    if !exists {
                        return Err(ApiError::BadRequest(
                            "asset is not a member of this smart album".into(),
                        ));
                    }
                }
            }
            ActivityTarget::Memory(mid) => {
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM memories WHERE id = $1 AND deleted_at IS NULL)",
                )
                .bind(mid.into_inner())
                .fetch_one(self.db.pool())
                .await?;
                if !exists {
                    return Err(ApiError::NotFound("memory not found".into()));
                }
                if let Some(asset_id) = req.asset_id {
                    let member: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM memory_assets WHERE memory_id = $1 AND asset_id = $2)",
                    )
                    .bind(mid.into_inner())
                    .bind(asset_id.into_inner())
                    .fetch_one(self.db.pool())
                    .await?;
                    if !member {
                        return Err(ApiError::BadRequest(
                            "asset is not a member of this memory".into(),
                        ));
                    }
                }
            }
        }

        if let Some(asset_id) = req.asset_id {
            let locked: Option<String> = sqlx::query_scalar(
                "SELECT visibility FROM assets WHERE id = $1 AND status <> 'deleted'",
            )
            .bind(asset_id.into_inner())
            .fetch_optional(self.db.pool())
            .await?;
            if locked.as_deref() == Some("locked") {
                return Err(ApiError::NotFound("asset not found".into()));
            }
        }

        let activity_id = ActivityId::new();
        let inserted = sqlx::query(
            "INSERT INTO activities (id, album_id, smart_album_id, memory_id, user_id, asset_id, comment, is_liked)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             RETURNING id, album_id, smart_album_id, memory_id, user_id, asset_id, comment, is_liked, created_at",
        )
        .bind(activity_id.into_inner())
        .bind(req.album_id.map(|a| a.into_inner()))
        .bind(req.smart_album_id.map(|s| s.into_inner()))
        .bind(req.memory_id.map(|m| m.into_inner()))
        .bind(principal.user_id.into_inner())
        .bind(req.asset_id.map(|a| a.into_inner()))
        .bind(comment_val)
        .bind(is_liked)
        .fetch_one(self.db.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e {
                if db_err.code().as_deref() == Some("23505") {
                    return ApiError::BadRequest("activity already liked".into());
                }
                if db_err.code().as_deref() == Some("23503") {
                    return ApiError::BadRequest("asset is not in album".into());
                }
            }
            ApiError::Database(e)
        })?;

        let user_row = sqlx::query(
            "SELECT id, email, name, profile_image_path, avatar_color, profile_changed_at,
                    is_admin, should_change_password, status, storage_label,
                    quota_size_in_bytes, quota_usage_in_bytes, cluster_group_id,
                    created_at, updated_at, deleted_at
               FROM users WHERE id = $1",
        )
        .bind(principal.user_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;

        Ok(activity_dto_from_row(&inserted, &user_row))
    }

    pub async fn list_activities(
        &self,
        principal: &Principal,
        target: ActivityTarget,
        asset_id: Option<AssetId>,
        level: Option<ActivityLevel>,
    ) -> ApiResult<Vec<ActivityResponseDto>> {
        let (kind, target_id) = target.resource_kind_and_id();
        let allowed = self
            .access
            .check_access(principal, kind, Permission::ActivityRead, target_id)
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("target not found or no access".into()));
        }

        let target_col = match target {
            ActivityTarget::Album(_) => "act.album_id",
            ActivityTarget::SmartAlbum(_) => "act.smart_album_id",
            ActivityTarget::Memory(_) => "act.memory_id",
        };

        let level_clause = match (asset_id, level) {
            (Some(_), _) => " AND act.asset_id = $2",
            (None, Some(ActivityLevel::Album)) => " AND act.asset_id IS NULL",
            (None, Some(ActivityLevel::Asset)) => " AND act.asset_id IS NOT NULL",
            (None, None) => "",
        };

        let sql = format!(
            "SELECT act.id AS act_id, act.album_id, act.smart_album_id, act.memory_id,
                    act.asset_id, act.comment, act.is_liked, act.created_at AS act_created_at,
                    u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                    u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                    u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                    u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at
               FROM activities act
               JOIN users u ON u.id = act.user_id
              WHERE {target_col} = $1 {level_clause}
              ORDER BY act.created_at ASC"
        );

        let mut q = sqlx::query(sqlx::AssertSqlSafe(sql)).bind(target_id);
        if let Some(aid) = asset_id {
            q = q.bind(aid.into_inner());
        }
        let rows = q.fetch_all(self.db.pool()).await?;

        Ok(rows
            .iter()
            .map(|r| {
                let is_liked: bool = r.get("is_liked");
                ActivityResponseDto {
                    id: ActivityId::from_uuid(r.get("act_id")),
                    album_id: r.get::<Option<Uuid>, _>("album_id").map(AlbumId::from_uuid),
                    smart_album_id: r
                        .get::<Option<Uuid>, _>("smart_album_id")
                        .map(SmartAlbumId::from_uuid),
                    memory_id: r
                        .get::<Option<Uuid>, _>("memory_id")
                        .map(MemoryId::from_uuid),
                    asset_id: r.get::<Option<Uuid>, _>("asset_id").map(AssetId::from_uuid),
                    comment: r.get("comment"),
                    kind: if is_liked {
                        ActivityKind::Like
                    } else {
                        ActivityKind::Comment
                    },
                    user: user_dto_from_row(r),
                    created_at: r.get("act_created_at"),
                }
            })
            .collect())
    }

    pub async fn delete_activity(
        &self,
        principal: &Principal,
        activity_id: ActivityId,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot delete activities".into(),
            ));
        }

        let row = sqlx::query(
            "SELECT act.user_id, act.album_id, act.smart_album_id, act.memory_id,
                    al.owner_id AS album_owner, sa.owner_id AS sa_owner, m.owner_id AS mem_owner
               FROM activities act
               LEFT JOIN albums al ON al.id = act.album_id
               LEFT JOIN smart_albums sa ON sa.id = act.smart_album_id
               LEFT JOIN memories m ON m.id = act.memory_id
              WHERE act.id = $1",
        )
        .bind(activity_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(r) = row else {
            return Err(ApiError::NotFound("activity not found".into()));
        };

        let caller = principal.user_id.into_inner();
        let author: Uuid = r.get("user_id");
        let parent_owner: Option<Uuid> = r
            .get::<Option<Uuid>, _>("album_owner")
            .or_else(|| r.get("sa_owner"))
            .or_else(|| r.get("mem_owner"));

        if author != caller && parent_owner != Some(caller) {
            return Err(ApiError::Forbidden(
                "only the author or resource owner can delete this activity".into(),
            ));
        }

        sqlx::query("DELETE FROM activities WHERE id = $1")
            .bind(activity_id.into_inner())
            .execute(self.db.pool())
            .await?;

        Ok(())
    }

    pub async fn get_statistics(
        &self,
        principal: &Principal,
        target: ActivityTarget,
        asset_id: Option<AssetId>,
    ) -> ApiResult<ActivityStatisticsDto> {
        let (kind, target_id) = target.resource_kind_and_id();
        let allowed = self
            .access
            .check_access(principal, kind, Permission::ActivityStatistics, target_id)
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("target not found or no access".into()));
        }

        let target_col = match target {
            ActivityTarget::Album(_) => "album_id",
            ActivityTarget::SmartAlbum(_) => "smart_album_id",
            ActivityTarget::Memory(_) => "memory_id",
        };

        let sql = format!(
            "SELECT
                COUNT(*) FILTER (WHERE is_liked = false) AS comments,
                COUNT(*) FILTER (WHERE is_liked = true) AS likes
               FROM activities
              WHERE {target_col} = $1
                AND ($2::uuid IS NULL OR asset_id = $2)"
        );

        let row = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(target_id)
            .bind(asset_id.map(|a| a.into_inner()))
            .fetch_one(self.db.pool())
            .await?;

        Ok(ActivityStatisticsDto {
            comments: row.get("comments"),
            likes: row.get("likes"),
        })
    }
}

fn activity_dto_from_row(
    act: &sqlx::postgres::PgRow,
    user: &sqlx::postgres::PgRow,
) -> ActivityResponseDto {
    let is_liked: bool = act.get("is_liked");
    ActivityResponseDto {
        id: ActivityId::from_uuid(act.get("id")),
        album_id: act.get::<Option<Uuid>, _>("album_id").map(AlbumId::from_uuid),
        smart_album_id: act
            .get::<Option<Uuid>, _>("smart_album_id")
            .map(SmartAlbumId::from_uuid),
        memory_id: act
            .get::<Option<Uuid>, _>("memory_id")
            .map(MemoryId::from_uuid),
        asset_id: act.get::<Option<Uuid>, _>("asset_id").map(AssetId::from_uuid),
        comment: act.get("comment"),
        kind: if is_liked {
            ActivityKind::Like
        } else {
            ActivityKind::Comment
        },
        user: user_dto_from_row(user),
        created_at: act.get("created_at"),
    }
}
