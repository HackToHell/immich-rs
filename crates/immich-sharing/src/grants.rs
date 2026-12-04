use chrono::{DateTime, Utc};
use immich_core::{
    ApiError, ApiResult, Clock, GrantId, GrantResponseDto, GrantRole, Principal, ResourceKind,
    SystemClock, UserGroupId, UserId,
};
use immich_db::{record_revocation, Db, Tx};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateGrantRequest {
    pub resource_type: ResourceKind,
    pub resource_id: Uuid,
    pub grantee_user_id: Option<UserId>,
    pub grantee_group_id: Option<UserGroupId>,
    pub role: GrantRole,
    pub can_download: Option<bool>,
    pub can_upload: Option<bool>,
    pub can_comment: Option<bool>,
    pub can_see_exif: Option<bool>,
    pub can_see_people: Option<bool>,
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateGrantRequest {
    pub role: Option<GrantRole>,
    pub can_download: Option<bool>,
    pub can_upload: Option<bool>,
    pub can_comment: Option<bool>,
    pub can_see_exif: Option<bool>,
    pub can_see_people: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub expires_at: Option<Option<DateTime<Utc>>>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct GrantService {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl GrantService {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    pub async fn create_grant(
        &self,
        principal: &Principal,
        req: CreateGrantRequest,
    ) -> ApiResult<GrantResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot manage grants".into(),
            ));
        }

        // Validate exclusive-arc principal
        match (req.grantee_user_id, req.grantee_group_id) {
            (Some(_), None) | (None, Some(_)) => {}
            _ => {
                return Err(ApiError::BadRequest(
                    "exactly one of granteeUserId or granteeGroupId must be set".into(),
                ));
            }
        }

        if req.resource_type == ResourceKind::PartnerCollection {
            if req.grantee_group_id.is_some() {
                return Err(ApiError::BadRequest(
                    "partner grants must target a user, not a user group".into(),
                ));
            }
            if req.grantee_user_id == Some(principal.user_id) {
                return Err(ApiError::BadRequest("cannot partner with yourself".into()));
            }
            if req.resource_id != principal.user_id.into_inner() {
                return Err(ApiError::Forbidden(
                    "cannot create partner grant for another user".into(),
                ));
            }
        }

        let mut tx = self.db.begin().await?;
        let caller = principal.user_id.into_inner();

        // Verify caller owns the target resource
        verify_resource_owner(&mut tx, caller, req.resource_type, req.resource_id).await?;

        // Verify grantee exists and cluster-group boundary for PersonGroup
        if let Some(uid) = req.grantee_user_id {
            let row = sqlx::query(
                "SELECT cluster_group_id, status, deleted_at FROM users WHERE id = $1",
            )
            .bind(uid.into_inner())
            .fetch_optional(tx.as_conn())
            .await?;
            let Some(u) = row else {
                return Err(ApiError::NotFound("grantee user not found".into()));
            };
            let status: String = u.get("status");
            let deleted_at: Option<DateTime<Utc>> = u.get("deleted_at");
            if status != "active" || deleted_at.is_some() {
                return Err(ApiError::BadRequest("grantee user is not active".into()));
            }
            if req.resource_type == ResourceKind::PersonGroup {
                let u_cg: Uuid = u.get("cluster_group_id");
                let pg_cg: Uuid = sqlx::query_scalar(
                    "SELECT cluster_group_id FROM person_groups WHERE id = $1",
                )
                .bind(req.resource_id)
                .fetch_one(tx.as_conn())
                .await?;
                if u_cg != pg_cg {
                    return Err(ApiError::Forbidden(
                        "person shares are restricted to users in the same cluster group".into(),
                    ));
                }
            }
        } else if let Some(gid) = req.grantee_group_id {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM user_groups WHERE id = $1 AND deleted_at IS NULL)",
            )
            .bind(gid.into_inner())
            .fetch_one(tx.as_conn())
            .await?;
            if !exists {
                return Err(ApiError::NotFound("grantee user group not found".into()));
            }
            if req.resource_type == ResourceKind::PersonGroup {
                let pg_cg: Uuid = sqlx::query_scalar(
                    "SELECT cluster_group_id FROM person_groups WHERE id = $1",
                )
                .bind(req.resource_id)
                .fetch_one(tx.as_conn())
                .await?;
                let foreign_members: bool = sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM user_group_members ugm
                        JOIN users u ON u.id = ugm.user_id
                        WHERE ugm.group_id = $1 AND u.cluster_group_id <> $2
                    )",
                )
                .bind(gid.into_inner())
                .bind(pg_cg)
                .fetch_one(tx.as_conn())
                .await?;
                if foreign_members {
                    return Err(ApiError::Forbidden(
                        "person group grants cannot include members from another cluster group"
                            .into(),
                    ));
                }
            }
        }

        let can_download = req.can_download.unwrap_or(true);
        let can_upload = req
            .can_upload
            .unwrap_or(matches!(req.role, GrantRole::Editor | GrantRole::Contributor));
        let can_comment = req.can_comment.unwrap_or(true);
        let can_see_exif = req.can_see_exif.unwrap_or(true);
        let can_see_people = req.can_see_people.unwrap_or(false);

        let id = GrantId::new();
        let (
            album_id,
            smart_album_id,
            memory_id,
            library_id,
            person_group_id,
            asset_id,
            partner_owner_id,
        ) = resource_columns(req.resource_type, req.resource_id);

        let row = sqlx::query(
            "INSERT INTO resource_grants (
                id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                grantee_user_id, grantee_group_id, role,
                can_download, can_upload, can_comment, can_see_exif, can_see_people,
                granted_by_id, expires_at
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18)
             RETURNING id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                       grantee_user_id, grantee_group_id, role,
                       can_download, can_upload, can_comment, can_see_exif, can_see_people,
                       granted_by_id, expires_at, created_at, updated_at",
        )
        .bind(id.into_inner())
        .bind(album_id)
        .bind(smart_album_id)
        .bind(memory_id)
        .bind(library_id)
        .bind(person_group_id)
        .bind(asset_id)
        .bind(partner_owner_id)
        .bind(req.grantee_user_id.map(|u| u.into_inner()))
        .bind(req.grantee_group_id.map(|g| g.into_inner()))
        .bind(req.role.as_str())
        .bind(can_download)
        .bind(can_upload)
        .bind(can_comment)
        .bind(can_see_exif)
        .bind(can_see_people)
        .bind(caller)
        .bind(req.expires_at)
        .fetch_one(tx.as_conn())
        .await
        .map_err(map_grant_conflict)?;

        tx.commit().await?;
        Ok(grant_dto_from_row(&row))
    }

    pub async fn update_grant(
        &self,
        principal: &Principal,
        grant_id: GrantId,
        req: UpdateGrantRequest,
    ) -> ApiResult<GrantResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot manage grants".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let existing = sqlx::query(
            "SELECT id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                    grantee_user_id, grantee_group_id, role,
                    can_download, can_upload, can_comment, can_see_exif, can_see_people,
                    granted_by_id, expires_at, created_at, updated_at
               FROM resource_grants
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(grant_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("grant not found".into()));
        };

        let granted_by: Uuid = row.get("granted_by_id");
        if granted_by != principal.user_id.into_inner() {
            let (rtype, rid) = extract_resource_from_row(&row);
            verify_resource_owner(&mut tx, principal.user_id.into_inner(), rtype, rid).await?;
        }

        let new_role = req
            .role
            .map(|r| r.as_str().to_string())
            .unwrap_or_else(|| row.get("role"));
        let can_download = req.can_download.unwrap_or_else(|| row.get("can_download"));
        let can_upload = req.can_upload.unwrap_or_else(|| row.get("can_upload"));
        let can_comment = req.can_comment.unwrap_or_else(|| row.get("can_comment"));
        let can_see_exif = req.can_see_exif.unwrap_or_else(|| row.get("can_see_exif"));
        let can_see_people = req
            .can_see_people
            .unwrap_or_else(|| row.get("can_see_people"));
        let expires_at = match req.expires_at {
            Some(v) => v,
            None => row.get("expires_at"),
        };

        let updated = sqlx::query(
            "UPDATE resource_grants
                SET role = $2,
                    can_download = $3,
                    can_upload = $4,
                    can_comment = $5,
                    can_see_exif = $6,
                    can_see_people = $7,
                    expires_at = $8
              WHERE id = $1
             RETURNING id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                       grantee_user_id, grantee_group_id, role,
                       can_download, can_upload, can_comment, can_see_exif, can_see_people,
                       granted_by_id, expires_at, created_at, updated_at",
        )
        .bind(grant_id.into_inner())
        .bind(new_role)
        .bind(can_download)
        .bind(can_upload)
        .bind(can_comment)
        .bind(can_see_exif)
        .bind(can_see_people)
        .bind(expires_at)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(grant_dto_from_row(&updated))
    }

    pub async fn revoke_grant(&self, principal: &Principal, grant_id: GrantId) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot manage grants".into(),
            ));
        }

        let now = self.clock.now();
        let caller = principal.user_id.into_inner();
        let mut tx = self.db.begin().await?;

        let existing = sqlx::query(
            "SELECT id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                    grantee_user_id, grantee_group_id, granted_by_id
               FROM resource_grants
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(grant_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("grant not found".into()));
        };

        let (rtype, rid) = extract_resource_from_row(&row);
        let granted_by: Uuid = row.get("granted_by_id");
        let grantee_user_id: Option<Uuid> = row.get("grantee_user_id");
        let grantee_group_id: Option<Uuid> = row.get("grantee_group_id");

        // Owner/grantor OR self-removal (if grantee_user_id == caller)
        if granted_by != caller && grantee_user_id != Some(caller) {
            verify_resource_owner(&mut tx, caller, rtype, rid).await?;
        }

        let affected_users =
            collect_grant_recipients(&mut tx, grantee_user_id, grantee_group_id).await?;

        sqlx::query("DELETE FROM resource_grants WHERE id = $1")
            .bind(grant_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        let trigger_fired_for_direct = grantee_user_id.is_some()
            && matches!(
                rtype,
                ResourceKind::Album | ResourceKind::PartnerCollection
            );

        apply_set_difference_revocations(
            &mut tx,
            now,
            rtype,
            rid,
            &affected_users,
            trigger_fired_for_direct,
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn list_grants_for_resource(
        &self,
        principal: &Principal,
        resource_type: ResourceKind,
        resource_id: Uuid,
    ) -> ApiResult<Vec<GrantResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list grants".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        verify_resource_owner(
            &mut tx,
            principal.user_id.into_inner(),
            resource_type,
            resource_id,
        )
        .await?;
        tx.commit().await?;

        let col = resource_column_name(resource_type);
        let sql = format!(
            "SELECT id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                    grantee_user_id, grantee_group_id, role,
                    can_download, can_upload, can_comment, can_see_exif, can_see_people,
                    granted_by_id, expires_at, created_at, updated_at
               FROM resource_grants
              WHERE {col} = $1
              ORDER BY created_at ASC"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(resource_id)
            .fetch_all(self.db.pool())
            .await?;

        Ok(rows.iter().map(grant_dto_from_row).collect())
    }

    pub async fn list_grants_for_user(
        &self,
        principal: &Principal,
        user_id: UserId,
    ) -> ApiResult<Vec<GrantResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list grants".into(),
            ));
        }
        if principal.user_id != user_id && !principal.is_admin {
            return Err(ApiError::Forbidden(
                "cannot list grants for another user".into(),
            ));
        }

        let now = self.clock.now();
        let rows = sqlx::query(
            "SELECT rg.id, rg.album_id, rg.smart_album_id, rg.memory_id, rg.library_id,
                    rg.person_group_id, rg.asset_id, rg.partner_owner_id,
                    rg.grantee_user_id, rg.grantee_group_id, rg.role,
                    rg.can_download, rg.can_upload, rg.can_comment, rg.can_see_exif, rg.can_see_people,
                    rg.granted_by_id, rg.expires_at, rg.created_at, rg.updated_at
               FROM resource_grants rg
              WHERE (rg.expires_at IS NULL OR rg.expires_at > $2)
                AND (
                    rg.grantee_user_id = $1
                    OR EXISTS (
                        SELECT 1 FROM user_group_members ugm
                        JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                        WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $1
                    )
                )
              ORDER BY rg.created_at ASC",
        )
        .bind(user_id.into_inner())
        .bind(now)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(grant_dto_from_row).collect())
    }

    /// Delete expired grants and emit set-difference revocation tombstones ONLY for recipients
    /// whose access is truly lost.
    pub async fn sweep_expired_grants(&self) -> ApiResult<u64> {
        let now = self.clock.now();
        let mut tx = self.db.begin().await?;

        let expired_rows = sqlx::query(
            "DELETE FROM resource_grants
              WHERE expires_at IS NOT NULL AND expires_at <= $1
             RETURNING album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                       grantee_user_id, grantee_group_id",
        )
        .bind(now)
        .fetch_all(tx.as_conn())
        .await?;

        let swept = expired_rows.len() as u64;

        for row in &expired_rows {
            let (rtype, rid) = extract_resource_from_row(row);
            let grantee_user_id: Option<Uuid> = row.get("grantee_user_id");
            let grantee_group_id: Option<Uuid> = row.get("grantee_group_id");
            let affected_users =
                collect_grant_recipients(&mut tx, grantee_user_id, grantee_group_id).await?;
            let trigger_fired = grantee_user_id.is_some()
                && matches!(
                    rtype,
                    ResourceKind::Album | ResourceKind::PartnerCollection
                );
            apply_set_difference_revocations(
                &mut tx,
                now,
                rtype,
                rid,
                &affected_users,
                trigger_fired,
            )
            .await?;
        }

        tx.commit().await?;
        Ok(swept)
    }
}

pub(crate) async fn collect_grant_recipients(
    tx: &mut Tx<'_>,
    grantee_user_id: Option<Uuid>,
    grantee_group_id: Option<Uuid>,
) -> ApiResult<Vec<Uuid>> {
    if let Some(uid) = grantee_user_id {
        return Ok(vec![uid]);
    }
    if let Some(gid) = grantee_group_id {
        let members: Vec<Uuid> = sqlx::query_scalar(
            "SELECT user_id FROM user_group_members WHERE group_id = $1",
        )
        .bind(gid)
        .fetch_all(tx.as_conn())
        .await?;
        return Ok(members);
    }
    Ok(Vec::new())
}

/// Check whether `user_id` STILL retains access to `(kind, resource_id)` after a grant or group
/// membership mutation in the current transaction.
pub(crate) async fn user_still_has_access_in_tx(
    tx: &mut Tx<'_>,
    now: DateTime<Utc>,
    user_id: Uuid,
    kind: ResourceKind,
    resource_id: Uuid,
) -> ApiResult<bool> {
    let has_access: bool = match kind {
        ResourceKind::Album => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM albums WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.album_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::SmartAlbum => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM smart_albums WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.smart_album_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::Memory => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM memories WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.memory_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::Library => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM libraries WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.library_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::PersonGroup => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1 AND owner_id = $2)
                    OR EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.person_group_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::Asset => {
            sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM assets WHERE id = $1 AND owner_id = $2 AND status <> 'deleted')
                    OR EXISTS(
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.asset_id = $1
                           AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                           AND (
                               rg.grantee_user_id = $2
                               OR EXISTS(
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                               )
                           )
                    )
                    OR EXISTS(
                        SELECT 1 FROM album_assets aa
                        JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL
                        WHERE aa.asset_id = $1
                          AND (
                              al.owner_id = $2
                              OR EXISTS(
                                  SELECT 1 FROM resource_grants rg
                                   WHERE rg.album_id = al.id
                                     AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                                     AND (
                                         rg.grantee_user_id = $2
                                         OR EXISTS(
                                             SELECT 1 FROM user_group_members ugm
                                             JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                             WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                                         )
                                     )
                              )
                          )
                    )
                    OR EXISTS(
                        SELECT 1 FROM assets a
                        JOIN resource_grants rg ON rg.partner_owner_id = a.owner_id
                        WHERE a.id = $1 AND rg.grantee_user_id = $2
                          AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                    )
                )",
            )
            .bind(resource_id)
            .bind(user_id)
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?
        }
        ResourceKind::PartnerCollection => {
            resource_id == user_id
                || sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM resource_grants
                         WHERE partner_owner_id = $1
                           AND grantee_user_id = $2
                           AND (expires_at IS NULL OR expires_at > $3)
                    )",
                )
                .bind(resource_id)
                .bind(user_id)
                .bind(now)
                .fetch_one(tx.as_conn())
                .await?
        }
    };

    Ok(has_access)
}

/// Emit per-recipient `sync_changelog` revocation tombstones ONLY for users whose access is truly lost.
/// If `trg_audit_grant_delete` already wrote a tombstone in the current transaction for a user who
/// STILL has access via another path, remove that spurious tombstone.
pub(crate) async fn apply_set_difference_revocations(
    tx: &mut Tx<'_>,
    now: DateTime<Utc>,
    kind: ResourceKind,
    resource_id: Uuid,
    affected_users: &[Uuid],
    trigger_fired_for_direct: bool,
) -> ApiResult<()> {
    let mut seen = HashSet::new();
    let entity_type = revocation_entity_type(kind);

    for &uid in affected_users {
        if !seen.insert(uid) {
            continue;
        }
        let still_has = user_still_has_access_in_tx(tx, now, uid, kind, resource_id).await?;
        if still_has {
            if trigger_fired_for_direct {
                // Remove spurious tombstone inserted by trg_audit_grant_delete when recipient
                // still retains access via another grant/group path.
                sqlx::query(
                    "DELETE FROM sync_changelog
                      WHERE txid = pg_current_xact_id()
                        AND entity_id = $1
                        AND recipient_user_id = $2
                        AND op = 'revoke'",
                )
                .bind(resource_id)
                .bind(uid)
                .execute(tx.as_conn())
                .await?;
            }
        } else if !trigger_fired_for_direct {
            record_revocation(
                tx,
                entity_type,
                resource_id,
                Some(uid),
                Some(uid),
                None,
                None,
            )
            .await?;
            // Also notify remaining album members to remove the revoked user from AlbumUsersV1
            if kind == ResourceKind::Album {
                record_revocation(
                    tx,
                    "AlbumUserDeleteV1",
                    resource_id,
                    Some(uid),
                    None,
                    None,
                    Some(resource_id),
                )
                .await?;
            }
        }
    }

    Ok(())
}

pub(crate) fn revocation_entity_type(kind: ResourceKind) -> &'static str {
    match kind {
        ResourceKind::Album => "AlbumDeleteV1",
        ResourceKind::SmartAlbum => "SmartAlbumDeleteV1",
        ResourceKind::Memory => "MemoryDeleteV1",
        ResourceKind::Library => "LibraryDeleteV1",
        ResourceKind::PersonGroup => "PersonDeleteV1",
        ResourceKind::Asset => "AssetDeleteV1",
        ResourceKind::PartnerCollection => "PartnerDeleteV1",
    }
}

async fn verify_resource_owner(
    tx: &mut Tx<'_>,
    caller: Uuid,
    kind: ResourceKind,
    resource_id: Uuid,
) -> ApiResult<()> {
    match kind {
        ResourceKind::Album => {
            let owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT owner_id FROM albums WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(resource_id)
            .fetch_optional(tx.as_conn())
            .await?;
            match owner {
                Some(o) if o == caller => Ok(()),
                Some(_) => Err(ApiError::Forbidden("not album owner".into())),
                None => Err(ApiError::NotFound("album not found".into())),
            }
        }
        ResourceKind::SmartAlbum => {
            let owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT owner_id FROM smart_albums WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(resource_id)
            .fetch_optional(tx.as_conn())
            .await?;
            match owner {
                Some(o) if o == caller => Ok(()),
                Some(_) => Err(ApiError::Forbidden("not smart album owner".into())),
                None => Err(ApiError::NotFound("smart album not found".into())),
            }
        }
        ResourceKind::Memory => {
            let owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT owner_id FROM memories WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(resource_id)
            .fetch_optional(tx.as_conn())
            .await?;
            match owner {
                Some(o) if o == caller => Ok(()),
                Some(_) => Err(ApiError::Forbidden("not memory owner".into())),
                None => Err(ApiError::NotFound("memory not found".into())),
            }
        }
        ResourceKind::Library => {
            let owner: Option<Uuid> = sqlx::query_scalar(
                "SELECT owner_id FROM libraries WHERE id = $1 AND deleted_at IS NULL",
            )
            .bind(resource_id)
            .fetch_optional(tx.as_conn())
            .await?;
            match owner {
                Some(o) if o == caller => Ok(()),
                Some(_) => Err(ApiError::Forbidden("not library owner".into())),
                None => Err(ApiError::NotFound("library not found".into())),
            }
        }
        ResourceKind::Asset => {
            let row = sqlx::query(
                "SELECT owner_id, visibility, status FROM assets WHERE id = $1 AND status <> 'deleted'",
            )
            .bind(resource_id)
            .fetch_optional(tx.as_conn())
            .await?;
            let Some(r) = row else {
                return Err(ApiError::NotFound("asset not found".into()));
            };
            let owner: Uuid = r.get("owner_id");
            let vis: String = r.get("visibility");
            let status: String = r.get("status");
            if owner != caller {
                return Err(ApiError::Forbidden("not asset owner".into()));
            }
            if vis == "locked" {
                return Err(ApiError::BadRequest(
                    "locked assets cannot be shared via grants".into(),
                ));
            }
            if status == "partial" {
                return Err(ApiError::BadRequest("partial assets cannot be shared".into()));
            }
            Ok(())
        }
        ResourceKind::PersonGroup => {
            let exists: bool =
                sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1)")
                    .bind(resource_id)
                    .fetch_one(tx.as_conn())
                    .await?;
            if !exists {
                return Err(ApiError::NotFound("person group not found".into()));
            }
            let has_access: bool = sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1 AND owner_id = $2)
                    OR EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1 AND owner_id = $2 AND deleted_at IS NULL)
                )",
            )
            .bind(resource_id)
            .bind(caller)
            .fetch_one(tx.as_conn())
            .await?;
            if !has_access {
                return Err(ApiError::Forbidden(
                    "caller does not own faces or profile for this person".into(),
                ));
            }
            Ok(())
        }
        ResourceKind::PartnerCollection => {
            if resource_id == caller {
                Ok(())
            } else {
                Err(ApiError::Forbidden(
                    "cannot manage partner grants for another user".into(),
                ))
            }
        }
    }
}

type ResourceColumnTuple = (
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
    Option<Uuid>,
);

fn resource_columns(kind: ResourceKind, id: Uuid) -> ResourceColumnTuple {
    match kind {
        ResourceKind::Album => (Some(id), None, None, None, None, None, None),
        ResourceKind::SmartAlbum => (None, Some(id), None, None, None, None, None),
        ResourceKind::Memory => (None, None, Some(id), None, None, None, None),
        ResourceKind::Library => (None, None, None, Some(id), None, None, None),
        ResourceKind::PersonGroup => (None, None, None, None, Some(id), None, None),
        ResourceKind::Asset => (None, None, None, None, None, Some(id), None),
        ResourceKind::PartnerCollection => (None, None, None, None, None, None, Some(id)),
    }
}

fn resource_column_name(kind: ResourceKind) -> &'static str {
    match kind {
        ResourceKind::Album => "album_id",
        ResourceKind::SmartAlbum => "smart_album_id",
        ResourceKind::Memory => "memory_id",
        ResourceKind::Library => "library_id",
        ResourceKind::PersonGroup => "person_group_id",
        ResourceKind::Asset => "asset_id",
        ResourceKind::PartnerCollection => "partner_owner_id",
    }
}

pub(crate) fn extract_resource_from_row(row: &sqlx::postgres::PgRow) -> (ResourceKind, Uuid) {
    if let Some(id) = row.get::<Option<Uuid>, _>("album_id") {
        return (ResourceKind::Album, id);
    }
    if let Some(id) = row.get::<Option<Uuid>, _>("smart_album_id") {
        return (ResourceKind::SmartAlbum, id);
    }
    if let Some(id) = row.get::<Option<Uuid>, _>("memory_id") {
        return (ResourceKind::Memory, id);
    }
    if let Some(id) = row.get::<Option<Uuid>, _>("library_id") {
        return (ResourceKind::Library, id);
    }
    if let Some(id) = row.get::<Option<Uuid>, _>("person_group_id") {
        return (ResourceKind::PersonGroup, id);
    }
    if let Some(id) = row.get::<Option<Uuid>, _>("asset_id") {
        return (ResourceKind::Asset, id);
    }
    let id = row
        .get::<Option<Uuid>, _>("partner_owner_id")
        .expect("resource_grants single resource invariant");
    (ResourceKind::PartnerCollection, id)
}

pub(crate) fn grant_dto_from_row(row: &sqlx::postgres::PgRow) -> GrantResponseDto {
    let (rtype, rid) = extract_resource_from_row(row);
    let rtype_str = match rtype {
        ResourceKind::Album => "album",
        ResourceKind::SmartAlbum => "smart_album",
        ResourceKind::Memory => "memory",
        ResourceKind::Library => "library",
        ResourceKind::PersonGroup => "person_group",
        ResourceKind::Asset => "asset",
        ResourceKind::PartnerCollection => "partner_collection",
    };
    let role_str: String = row.get("role");
    let role = match role_str.as_str() {
        "editor" => GrantRole::Editor,
        "contributor" => GrantRole::Contributor,
        _ => GrantRole::Viewer,
    };
    GrantResponseDto {
        id: GrantId::from_uuid(row.get("id")),
        resource_type: rtype_str.to_string(),
        resource_id: rid,
        grantee_user_id: row
            .get::<Option<Uuid>, _>("grantee_user_id")
            .map(UserId::from_uuid),
        grantee_group_id: row
            .get::<Option<Uuid>, _>("grantee_group_id")
            .map(UserGroupId::from_uuid),
        role,
        can_download: row.get("can_download"),
        can_upload: row.get("can_upload"),
        can_comment: row.get("can_comment"),
        can_see_exif: row.get("can_see_exif"),
        can_see_people: row.get("can_see_people"),
        granted_by_id: UserId::from_uuid(row.get("granted_by_id")),
        expires_at: row.get("expires_at"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn map_grant_conflict(e: sqlx::Error) -> ApiError {
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some("23505")
    {
        return ApiError::Conflict("grant already exists for this resource and principal".into());
    }
    ApiError::Database(e)
}
