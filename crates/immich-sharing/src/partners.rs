use crate::albums::user_dto_from_row;
use crate::grants::{apply_set_difference_revocations, collect_grant_recipients};
use chrono::{DateTime, Utc};
use immich_core::{
    ApiError, ApiResult, Clock, Principal, ResourceKind, SharingDirection, SystemClock, UserId,
    UserResponseDto,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::sync::Arc;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartnerResponseDto {
    #[serde(flatten)]
    pub user: UserResponseDto,
    pub in_timeline: bool,
}

#[derive(Clone)]
pub struct PartnerService {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl PartnerService {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    pub async fn create_partner(
        &self,
        principal: &Principal,
        shared_with_id: UserId,
        in_timeline: Option<bool>,
    ) -> ApiResult<PartnerResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot manage partners".into(),
            ));
        }
        if principal.user_id == shared_with_id {
            return Err(ApiError::BadRequest(
                "cannot add yourself as a partner".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let target_active: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL)",
        )
        .bind(shared_with_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        if !target_active {
            return Err(ApiError::NotFound("partner user not found".into()));
        }

        let shared_by = principal.user_id.into_inner();
        let shared_with = shared_with_id.into_inner();

        sqlx::query(
            "INSERT INTO resource_grants (partner_owner_id, grantee_user_id, role, can_download, can_upload, can_comment, granted_by_id)
             VALUES ($1, $2, 'viewer', true, false, false, $1)
             ON CONFLICT (partner_owner_id, grantee_user_id) WHERE partner_owner_id IS NOT NULL AND grantee_user_id IS NOT NULL
             DO NOTHING",
        )
        .bind(shared_by)
        .bind(shared_with)
        .execute(tx.as_conn())
        .await?;

        // Grantee-owned preference: only initialize if absent (or when explicit)
        sqlx::query(
            "INSERT INTO partner_preferences (shared_by_id, shared_with_id, in_timeline)
             VALUES ($1, $2, $3)
             ON CONFLICT (shared_by_id, shared_with_id) DO NOTHING",
        )
        .bind(shared_by)
        .bind(shared_with)
        .bind(in_timeline.unwrap_or(false))
        .execute(tx.as_conn())
        .await?;

        let row = sqlx::query(
            "SELECT u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                    u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                    u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                    u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at,
                    vp.in_timeline
               FROM v_partners vp
               JOIN users u ON u.id = vp.shared_with_id
              WHERE vp.shared_by_id = $1 AND vp.shared_with_id = $2",
        )
        .bind(shared_by)
        .bind(shared_with)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(PartnerResponseDto {
            user: user_dto_from_row(&row),
            in_timeline: row.get("in_timeline"),
        })
    }

    pub async fn remove_partner(
        &self,
        principal: &Principal,
        shared_with_id: UserId,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot manage partners".into(),
            ));
        }

        let now = self.clock.now();
        let mut tx = self.db.begin().await?;
        let shared_by = principal.user_id.into_inner();
        let shared_with = shared_with_id.into_inner();

        let deleted = sqlx::query(
            "DELETE FROM resource_grants
              WHERE partner_owner_id = $1 AND grantee_user_id = $2
             RETURNING grantee_user_id",
        )
        .bind(shared_by)
        .bind(shared_with)
        .fetch_optional(tx.as_conn())
        .await?;

        if deleted.is_none() {
            return Err(ApiError::NotFound("partner relationship not found".into()));
        }

        sqlx::query(
            "DELETE FROM partner_preferences WHERE shared_by_id = $1 AND shared_with_id = $2",
        )
        .bind(shared_by)
        .bind(shared_with)
        .execute(tx.as_conn())
        .await?;

        let recipients = collect_grant_recipients(&mut tx, Some(shared_with), None).await?;
        apply_set_difference_revocations(
            &mut tx,
            now,
            ResourceKind::PartnerCollection,
            shared_by,
            &recipients,
            true,
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Update grantee-owned `partner_preferences.in_timeline` (caller is `shared_with_id`, partner is `shared_by_id`).
    pub async fn update_partner_preferences(
        &self,
        principal: &Principal,
        shared_by_id: UserId,
        in_timeline: bool,
    ) -> ApiResult<PartnerResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update partner preferences".into(),
            ));
        }

        let now = self.clock.now();
        let shared_by = shared_by_id.into_inner();
        let shared_with = principal.user_id.into_inner();

        let mut tx = self.db.begin().await?;
        let active: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM resource_grants
                 WHERE partner_owner_id = $1
                   AND grantee_user_id = $2
                   AND (expires_at IS NULL OR expires_at > $3)
            )",
        )
        .bind(shared_by)
        .bind(shared_with)
        .bind(now)
        .fetch_one(tx.as_conn())
        .await?;

        if !active {
            return Err(ApiError::NotFound("partner relationship not found".into()));
        }

        sqlx::query(
            "INSERT INTO partner_preferences (shared_by_id, shared_with_id, in_timeline)
             VALUES ($1, $2, $3)
             ON CONFLICT (shared_by_id, shared_with_id)
             DO UPDATE SET in_timeline = EXCLUDED.in_timeline",
        )
        .bind(shared_by)
        .bind(shared_with)
        .bind(in_timeline)
        .execute(tx.as_conn())
        .await?;

        let row = sqlx::query(
            "SELECT u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                    u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                    u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                    u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at,
                    vp.in_timeline
               FROM v_partners vp
               JOIN users u ON u.id = vp.shared_by_id
              WHERE vp.shared_by_id = $1 AND vp.shared_with_id = $2",
        )
        .bind(shared_by)
        .bind(shared_with)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(PartnerResponseDto {
            user: user_dto_from_row(&row),
            in_timeline: row.get("in_timeline"),
        })
    }

    pub async fn list_partners(
        &self,
        principal: &Principal,
        direction: SharingDirection,
    ) -> ApiResult<Vec<PartnerResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list partners".into(),
            ));
        }

        let uid = principal.user_id.into_inner();
        let sql = match direction {
            SharingDirection::SharedBy => {
                "SELECT u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                        u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                        u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                        u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at,
                        vp.in_timeline
                   FROM v_partners vp
                   JOIN users u ON u.id = vp.shared_with_id
                  WHERE vp.shared_by_id = $1
                    AND u.deleted_at IS NULL
                  ORDER BY vp.created_at ASC"
            }
            SharingDirection::SharedWith => {
                "SELECT u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                        u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                        u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                        u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at,
                        vp.in_timeline
                   FROM v_partners vp
                   JOIN users u ON u.id = vp.shared_by_id
                  WHERE vp.shared_with_id = $1
                    AND u.deleted_at IS NULL
                  ORDER BY vp.created_at ASC"
            }
        };

        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(uid)
            .fetch_all(self.db.pool())
            .await?;

        Ok(rows
            .iter()
            .map(|r| PartnerResponseDto {
                user: user_dto_from_row(r),
                in_timeline: r.get("in_timeline"),
            })
            .collect())
    }

    pub async fn get_partner_expires_at(
        &self,
        shared_by_id: UserId,
        shared_with_id: UserId,
    ) -> ApiResult<Option<DateTime<Utc>>> {
        let exp: Option<Option<DateTime<Utc>>> = sqlx::query_scalar(
            "SELECT expires_at FROM resource_grants WHERE partner_owner_id = $1 AND grantee_user_id = $2",
        )
        .bind(shared_by_id.into_inner())
        .bind(shared_with_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;
        Ok(exp.flatten())
    }
}
