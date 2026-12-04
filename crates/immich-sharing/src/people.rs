use crate::access::UnifiedAccessEvaluator;
use crate::albums::user_dto_from_row;
use crate::grants::{apply_set_difference_revocations, grant_dto_from_row};
use chrono::{DateTime, NaiveDate, Utc};
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, Clock, ClusterGroupId, FaceId, GrantId, GrantResponseDto,
    GrantRole, Permission, PersonGroupId, PersonResponseDto, PersonUpdateStrategy, Principal,
    ResourceKind, SystemClock, UserId, UserResponseDto,
};
use immich_db::{advisory_xact_lock, uuid_lock_key, Db, LockNamespace, Tx};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateClusterGroupRequest {
    /// If set, invites `target_user_id` into caller's cluster group; otherwise requests to join `cluster_group_id`.
    pub target_user_id: Option<UserId>,
    pub cluster_group_id: Option<ClusterGroupId>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusterGroupRequestDto {
    pub id: Uuid,
    pub cluster_group_id: ClusterGroupId,
    pub user_id: UserId,
    pub invited_by_id: Option<UserId>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdatePersonRequest {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub birth_date: Option<Option<NaiveDate>>,
    pub is_hidden: Option<bool>,
    pub is_favorite: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub color: Option<Option<String>>,
    pub feature_face_asset_id: Option<FaceId>,
    pub update_strategy: Option<PersonUpdateStrategy>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct ClusterGroupAndPeopleService {
    db: Db,
    access: UnifiedAccessEvaluator,
    clock: Arc<dyn Clock>,
}

impl ClusterGroupAndPeopleService {
    pub fn new(db: Db) -> Self {
        Self {
            access: UnifiedAccessEvaluator::new(db.clone()),
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self {
            access: UnifiedAccessEvaluator::with_clock(db.clone(), clock.clone()),
            db,
            clock,
        }
    }

    pub async fn create_request(
        &self,
        principal: &Principal,
        req: CreateClusterGroupRequest,
    ) -> ApiResult<ClusterGroupRequestDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create cluster group requests".into(),
            ));
        }

        let caller = principal.user_id.into_inner();
        let (target_cg, target_user, invited_by): (Uuid, Uuid, Option<Uuid>) =
            if let Some(target_uid) = req.target_user_id {
                let cg = req
                    .cluster_group_id
                    .unwrap_or(principal.cluster_group_id)
                    .into_inner();
                if cg != principal.cluster_group_id.into_inner() {
                    return Err(ApiError::Forbidden(
                        "can only invite users to your own cluster group".into(),
                    ));
                }
                (cg, target_uid.into_inner(), Some(caller))
            } else if let Some(cg) = req.cluster_group_id {
                (cg.into_inner(), caller, None)
            } else {
                return Err(ApiError::BadRequest(
                    "must provide targetUserId or clusterGroupId".into(),
                ));
            };

        let existing_cg: Option<Uuid> = sqlx::query_scalar(
            "SELECT cluster_group_id FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL",
        )
        .bind(target_user)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(current_cg) = existing_cg else {
            return Err(ApiError::NotFound("target user not found".into()));
        };
        if current_cg == target_cg {
            return Err(ApiError::BadRequest(
                "user is already in this cluster group".into(),
            ));
        }

        let cg_exists: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM cluster_groups WHERE id = $1)")
                .bind(target_cg)
                .fetch_one(self.db.pool())
                .await?;
        if !cg_exists {
            return Err(ApiError::NotFound("cluster group not found".into()));
        }

        let id = Uuid::now_v7();
        let row = sqlx::query(
            "INSERT INTO cluster_group_requests (id, cluster_group_id, user_id, invited_by_id)
             VALUES ($1, $2, $3, $4)
             RETURNING id, cluster_group_id, user_id, invited_by_id, created_at",
        )
        .bind(id)
        .bind(target_cg)
        .bind(target_user)
        .bind(invited_by)
        .fetch_one(self.db.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict("cluster group request already exists".into());
            }
            ApiError::Database(e)
        })?;

        Ok(ClusterGroupRequestDto {
            id: row.get("id"),
            cluster_group_id: ClusterGroupId::from_uuid(row.get("cluster_group_id")),
            user_id: UserId::from_uuid(row.get("user_id")),
            invited_by_id: row
                .get::<Option<Uuid>, _>("invited_by_id")
                .map(UserId::from_uuid),
            created_at: row.get("created_at"),
        })
    }

    pub async fn list_requests(
        &self,
        principal: &Principal,
    ) -> ApiResult<Vec<ClusterGroupRequestDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list cluster group requests".into(),
            ));
        }

        let rows = sqlx::query(
            "SELECT id, cluster_group_id, user_id, invited_by_id, created_at
               FROM cluster_group_requests
              WHERE user_id = $1 OR cluster_group_id = $2
              ORDER BY created_at DESC",
        )
        .bind(principal.user_id.into_inner())
        .bind(principal.cluster_group_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| ClusterGroupRequestDto {
                id: r.get("id"),
                cluster_group_id: ClusterGroupId::from_uuid(r.get("cluster_group_id")),
                user_id: UserId::from_uuid(r.get("user_id")),
                invited_by_id: r
                    .get::<Option<Uuid>, _>("invited_by_id")
                    .map(UserId::from_uuid),
                created_at: r.get("created_at"),
            })
            .collect())
    }

    /// Atomically accept a cluster-group request, moving user and unshared person groups under
    /// `LockNamespace::ClusterGroup` while forking any person groups shared with users in the old cluster.
    pub async fn accept_request(
        &self,
        principal: &Principal,
        request_id: Uuid,
    ) -> ApiResult<ClusterGroupId> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot accept cluster group requests".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let req_row = sqlx::query(
            "SELECT id, cluster_group_id, user_id, invited_by_id
               FROM cluster_group_requests
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(request_id)
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(req_row) = req_row else {
            return Err(ApiError::NotFound("cluster group request not found".into()));
        };

        let target_cg: Uuid = req_row.get("cluster_group_id");
        let moving_uid: Uuid = req_row.get("user_id");
        let invited_by: Option<Uuid> = req_row.get("invited_by_id");
        let caller = principal.user_id.into_inner();

        if invited_by.is_some() {
            if moving_uid != caller {
                return Err(ApiError::Forbidden(
                    "only the invited user can accept an invitation".into(),
                ));
            }
        } else if principal.cluster_group_id.into_inner() != target_cg {
            return Err(ApiError::Forbidden(
                "only a member of the target cluster group can accept a join request".into(),
            ));
        }

        let old_cg: Uuid =
            sqlx::query_scalar("SELECT cluster_group_id FROM users WHERE id = $1 FOR UPDATE")
                .bind(moving_uid)
                .fetch_one(tx.as_conn())
                .await?;

        if old_cg != target_cg {
            // Lock cluster groups in deterministic order to avoid deadlocks
            let (first_cg, second_cg) = if old_cg < target_cg {
                (old_cg, target_cg)
            } else {
                (target_cg, old_cg)
            };
            advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(first_cg))
                .await?;
            advisory_xact_lock(
                &mut tx,
                LockNamespace::ClusterGroup,
                uuid_lock_key(second_cg),
            )
            .await?;

            self.move_user_between_clusters(&mut tx, moving_uid, old_cg, target_cg)
                .await?;
        }

        sqlx::query("DELETE FROM cluster_group_requests WHERE id = $1")
            .bind(request_id)
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        Ok(ClusterGroupId::from_uuid(target_cg))
    }

    pub async fn delete_request(&self, principal: &Principal, request_id: Uuid) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete cluster group requests".into(),
            ));
        }

        let res = sqlx::query(
            "DELETE FROM cluster_group_requests
              WHERE id = $1
                AND (user_id = $2 OR invited_by_id = $2 OR cluster_group_id = $3)",
        )
        .bind(request_id)
        .bind(principal.user_id.into_inner())
        .bind(principal.cluster_group_id.into_inner())
        .execute(self.db.pool())
        .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("cluster group request not found".into()));
        }
        Ok(())
    }

    /// Leave the current cluster group into a fresh isolated cluster group, cleanly forking any
    /// shared person groups without disturbing remaining cluster members.
    pub async fn leave_cluster_group(&self, principal: &Principal) -> ApiResult<ClusterGroupId> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot leave cluster groups".into(),
            ));
        }

        let uid = principal.user_id.into_inner();
        let mut tx = self.db.begin().await?;
        let old_cg: Uuid =
            sqlx::query_scalar("SELECT cluster_group_id FROM users WHERE id = $1 FOR UPDATE")
                .bind(uid)
                .fetch_one(tx.as_conn())
                .await?;

        advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(old_cg)).await?;

        let other_members: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM users WHERE cluster_group_id = $1 AND id <> $2 AND deleted_at IS NULL)",
        )
        .bind(old_cg)
        .bind(uid)
        .fetch_one(tx.as_conn())
        .await?;

        if !other_members {
            return Err(ApiError::BadRequest(
                "cannot leave cluster group when you are the only member".into(),
            ));
        }

        let new_cg = ClusterGroupId::new().into_inner();
        sqlx::query("INSERT INTO cluster_groups (id, name) VALUES ($1, NULL)")
            .bind(new_cg)
            .execute(tx.as_conn())
            .await?;

        self.move_user_between_clusters(&mut tx, uid, old_cg, new_cg)
            .await?;

        tx.commit().await?;
        Ok(ClusterGroupId::from_uuid(new_cg))
    }

    async fn move_user_between_clusters(
        &self,
        tx: &mut Tx<'_>,
        moving_uid: Uuid,
        old_cg: Uuid,
        target_cg: Uuid,
    ) -> ApiResult<()> {
        let now = self.clock.now();

        // Revoke cross-user person_group_id grants involving `moving_uid` in `old_cg`
        let removed_grants = sqlx::query(
            "DELETE FROM resource_grants
              WHERE person_group_id IS NOT NULL
                AND (granted_by_id = $1 OR grantee_user_id = $1)
             RETURNING person_group_id, grantee_user_id, grantee_group_id",
        )
        .bind(moving_uid)
        .fetch_all(tx.as_conn())
        .await?;

        for rg in &removed_grants {
            let pg_id: Uuid = rg.get("person_group_id");
            let mut affected = Vec::new();
            if let Some(gu) = rg.get::<Option<Uuid>, _>("grantee_user_id") {
                affected.push(gu);
            }
            if let Some(gg) = rg.get::<Option<Uuid>, _>("grantee_group_id") {
                let members: Vec<Uuid> = sqlx::query_scalar(
                    "SELECT user_id FROM user_group_members WHERE group_id = $1",
                )
                .bind(gg)
                .fetch_all(tx.as_conn())
                .await?;
                affected.extend(members);
            }
            apply_set_difference_revocations(
                tx,
                now,
                ResourceKind::PersonGroup,
                pg_id,
                &affected,
                false,
            )
            .await?;
        }

        // Find all person_groups in `old_cg` referenced by `moving_uid`
        let user_pgs: Vec<Uuid> = sqlx::query_scalar(
            "SELECT DISTINCT pg.id
               FROM person_groups pg
              WHERE pg.cluster_group_id = $1
                AND (
                    EXISTS(SELECT 1 FROM asset_faces af WHERE af.person_group_id = pg.id AND af.owner_id = $2)
                    OR EXISTS(SELECT 1 FROM person_profiles pp WHERE pp.person_group_id = pg.id AND pp.owner_id = $2)
                )",
        )
        .bind(old_cg)
        .bind(moving_uid)
        .fetch_all(tx.as_conn())
        .await?;

        // Update user's cluster_group_id first (note deferred FKs check at COMMIT)
        sqlx::query("UPDATE users SET cluster_group_id = $2 WHERE id = $1")
            .bind(moving_uid)
            .bind(target_cg)
            .execute(tx.as_conn())
            .await?;

        for pg_id in user_pgs {
            let shared_with_other: bool = sqlx::query_scalar(
                "SELECT (
                    EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1 AND owner_id <> $2)
                    OR EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1 AND owner_id <> $2)
                )",
            )
            .bind(pg_id)
            .bind(moving_uid)
            .fetch_one(tx.as_conn())
            .await?;

            if !shared_with_other {
                // Sole owner in old_cg: move person_group directly to target_cg
                sqlx::query("UPDATE person_groups SET cluster_group_id = $2 WHERE id = $1")
                    .bind(pg_id)
                    .bind(target_cg)
                    .execute(tx.as_conn())
                    .await?;
            } else {
                // Shared with others in old_cg: fork a clean person_group in target_cg
                let forked_pg = Uuid::now_v7();
                sqlx::query(
                    "INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)",
                )
                .bind(forked_pg)
                .bind(target_cg)
                .execute(tx.as_conn())
                .await?;

                sqlx::query(
                    "INSERT INTO person_group_centroids (person_group_id, embedding_space_id, centroid, sample_count)
                     SELECT $2, embedding_space_id, centroid, sample_count
                       FROM person_group_centroids
                      WHERE person_group_id = $1
                     ON CONFLICT DO NOTHING",
                )
                .bind(pg_id)
                .bind(forked_pg)
                .execute(tx.as_conn())
                .await?;

                // Re-point moving user's faces to forked_pg
                sqlx::query(
                    "UPDATE asset_faces
                        SET person_group_id = $3, cluster_group_id = $4
                      WHERE person_group_id = $1 AND owner_id = $2",
                )
                .bind(pg_id)
                .bind(moving_uid)
                .bind(forked_pg)
                .bind(target_cg)
                .execute(tx.as_conn())
                .await?;

                // Re-point moving user's person_profile to forked_pg, clearing face_asset_id if it belongs to another user
                sqlx::query(
                    "UPDATE person_profiles pp
                        SET person_group_id = $3,
                            cluster_group_id = $4,
                            face_asset_id = CASE
                                WHEN EXISTS(SELECT 1 FROM asset_faces af WHERE af.id = pp.face_asset_id AND af.owner_id = $2)
                                THEN pp.face_asset_id
                                ELSE NULL
                            END,
                            thumbnail_path = CASE
                                WHEN EXISTS(SELECT 1 FROM asset_faces af WHERE af.id = pp.face_asset_id AND af.owner_id = $2)
                                THEN pp.thumbnail_path
                                ELSE ''
                            END
                      WHERE pp.person_group_id = $1 AND pp.owner_id = $2",
                )
                .bind(pg_id)
                .bind(moving_uid)
                .bind(forked_pg)
                .bind(target_cg)
                .execute(tx.as_conn())
                .await?;
            }
        }

        // Ensure all faces & profiles owned by moving_uid carry target_cg
        sqlx::query("UPDATE asset_faces SET cluster_group_id = $2 WHERE owner_id = $1")
            .bind(moving_uid)
            .bind(target_cg)
            .execute(tx.as_conn())
            .await?;

        sqlx::query("UPDATE person_profiles SET cluster_group_id = $2 WHERE owner_id = $1")
            .bind(moving_uid)
            .bind(target_cg)
            .execute(tx.as_conn())
            .await?;

        Ok(())
    }

    pub async fn list_users(&self, principal: &Principal) -> ApiResult<Vec<UserResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list cluster group users".into(),
            ));
        }

        let rows = sqlx::query(
            "SELECT id, email, name, profile_image_path, avatar_color, profile_changed_at,
                    is_admin, should_change_password, status, storage_label,
                    quota_size_in_bytes, quota_usage_in_bytes, cluster_group_id,
                    created_at, updated_at, deleted_at
               FROM users
              WHERE cluster_group_id = $1 AND deleted_at IS NULL
              ORDER BY created_at ASC",
        )
        .bind(principal.cluster_group_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(user_dto_from_row).collect())
    }

    pub async fn list_people(
        &self,
        principal: &Principal,
        with_hidden: bool,
    ) -> ApiResult<Vec<PersonResponseDto>> {
        if principal.is_shared_link() && !principal.show_people() {
            return Ok(Vec::new());
        }
        let owner_id = if let Some(ref link) = principal.shared_link {
            link.owner_id.into_inner()
        } else {
            principal.user_id.into_inner()
        };

        let rows = sqlx::query(
            "SELECT person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at
               FROM person_profiles
              WHERE owner_id = $1
                AND ($2 OR is_hidden = false)
              ORDER BY is_favorite DESC, name ASC, person_group_id ASC",
        )
        .bind(owner_id)
        .bind(with_hidden)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(person_dto_from_row).collect())
    }

    pub async fn get_person(
        &self,
        principal: &Principal,
        person_group_id: PersonGroupId,
    ) -> ApiResult<PersonResponseDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::PersonGroup,
                Permission::PersonRead,
                person_group_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("person not found or no access".into()));
        }

        let row = sqlx::query(
            "SELECT person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at
               FROM person_profiles
              WHERE person_group_id = $1
              ORDER BY CASE WHEN owner_id = $2 THEN 0 ELSE 1 END ASC
              LIMIT 1",
        )
        .bind(person_group_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("person profile not found".into()));
        };
        Ok(person_dto_from_row(&row))
    }

    pub async fn update_person(
        &self,
        principal: &Principal,
        person_group_id: PersonGroupId,
        req: UpdatePersonRequest,
    ) -> ApiResult<PersonResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update people".into(),
            ));
        }

        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::PersonGroup,
                Permission::PersonUpdate,
                person_group_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden("no write access to this person".into()));
        }

        let uid = principal.user_id.into_inner();
        let cg_id = principal.cluster_group_id.into_inner();
        let pg_id = person_group_id.into_inner();
        let strategy = req.update_strategy.unwrap_or(PersonUpdateStrategy::SelfOnly);

        let mut tx = self.db.begin().await?;

        // Ensure caller's profile row exists (if accessing via editor grant without a row yet)
        sqlx::query(
            "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name)
             VALUES ($1, $2, $3, '')
             ON CONFLICT (owner_id, person_group_id) DO NOTHING",
        )
        .bind(uid)
        .bind(pg_id)
        .bind(cg_id)
        .execute(tx.as_conn())
        .await?;

        let current = sqlx::query(
            "SELECT name, birth_date, is_hidden, is_favorite, color, face_asset_id
               FROM person_profiles
              WHERE owner_id = $1 AND person_group_id = $2
              FOR UPDATE",
        )
        .bind(uid)
        .bind(pg_id)
        .fetch_one(tx.as_conn())
        .await?;

        let name: String = req.name.unwrap_or_else(|| current.get("name"));
        let birth_date: Option<NaiveDate> = match req.birth_date {
            Some(v) => v,
            None => current.get("birth_date"),
        };
        let is_hidden: bool = req.is_hidden.unwrap_or_else(|| current.get("is_hidden"));
        let is_favorite: bool = req
            .is_favorite
            .unwrap_or_else(|| current.get("is_favorite"));
        let color: Option<String> = match req.color {
            Some(v) => v,
            None => current.get("color"),
        };

        let face_asset_id: Option<Uuid> = if let Some(fid) = req.feature_face_asset_id {
            let valid: bool = sqlx::query_scalar(
                "SELECT EXISTS(
                    SELECT 1 FROM asset_faces
                     WHERE id = $1
                       AND person_group_id = $2
                       AND cluster_group_id = $3
                       AND deleted_at IS NULL
                       AND asset_visibility <> 'locked'
                )",
            )
            .bind(fid.into_inner())
            .bind(pg_id)
            .bind(cg_id)
            .fetch_one(tx.as_conn())
            .await?;
            if !valid {
                return Err(ApiError::BadRequest(
                    "feature face must belong to this person and not be on a locked asset".into(),
                ));
            }
            Some(fid.into_inner())
        } else {
            current.get("face_asset_id")
        };

        // Update caller's own profile
        sqlx::query(
            "UPDATE person_profiles
                SET name = $3, birth_date = $4, is_hidden = $5, is_favorite = $6, color = $7, face_asset_id = $8
              WHERE owner_id = $1 AND person_group_id = $2",
        )
        .bind(uid)
        .bind(pg_id)
        .bind(&name)
        .bind(birth_date)
        .bind(is_hidden)
        .bind(is_favorite)
        .bind(&color)
        .bind(face_asset_id)
        .execute(tx.as_conn())
        .await?;

        // If `everyone`, propagate shared identity fields (name, birth_date) to all other users
        // sharing this person_group in the same cluster_group.
        if strategy == PersonUpdateStrategy::Everyone {
            sqlx::query(
                "UPDATE person_profiles
                    SET name = $3, birth_date = $4
                  WHERE person_group_id = $1
                    AND cluster_group_id = $2
                    AND owner_id <> $5",
            )
            .bind(pg_id)
            .bind(cg_id)
            .bind(&name)
            .bind(birth_date)
            .bind(uid)
            .execute(tx.as_conn())
            .await?;
        }

        let updated = sqlx::query(
            "SELECT person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at
               FROM person_profiles
              WHERE owner_id = $1 AND person_group_id = $2",
        )
        .bind(uid)
        .bind(pg_id)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(person_dto_from_row(&updated))
    }

    /// Share a person within the same cluster group via `resource_grants.person_group_id` AND
    /// auto-create the recipient's `person_profiles` row (never copying a locked face reference).
    pub async fn share_person(
        &self,
        principal: &Principal,
        person_group_id: PersonGroupId,
        grantee_user_id: UserId,
        role: GrantRole,
    ) -> ApiResult<GrantResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot share people".into(),
            ));
        }

        let caller = principal.user_id.into_inner();
        let pg_id = person_group_id.into_inner();
        let grantee = grantee_user_id.into_inner();
        if caller == grantee {
            return Err(ApiError::BadRequest(
                "cannot share a person with yourself".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let pg_cg: Option<Uuid> =
            sqlx::query_scalar("SELECT cluster_group_id FROM person_groups WHERE id = $1")
                .bind(pg_id)
                .fetch_optional(tx.as_conn())
                .await?;
        let Some(pg_cg) = pg_cg else {
            return Err(ApiError::NotFound("person group not found".into()));
        };

        if pg_cg != principal.cluster_group_id.into_inner() {
            return Err(ApiError::Forbidden(
                "person group belongs to another cluster group".into(),
            ));
        }

        let grantee_cg: Option<Uuid> = sqlx::query_scalar(
            "SELECT cluster_group_id FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL",
        )
        .bind(grantee)
        .fetch_optional(tx.as_conn())
        .await?;
        let Some(grantee_cg) = grantee_cg else {
            return Err(ApiError::NotFound("recipient user not found".into()));
        };
        if grantee_cg != pg_cg {
            return Err(ApiError::Forbidden(
                "person sharing is only allowed within the same cluster group".into(),
            ));
        }

        let has_person: bool = sqlx::query_scalar(
            "SELECT (
                EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1 AND owner_id = $2)
                OR EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1 AND owner_id = $2 AND deleted_at IS NULL)
            )",
        )
        .bind(pg_id)
        .bind(caller)
        .fetch_one(tx.as_conn())
        .await?;
        if !has_person {
            return Err(ApiError::Forbidden(
                "caller does not own faces or profile for this person".into(),
            ));
        }

        let grant_id = GrantId::new();
        let grant_row = sqlx::query(
            "INSERT INTO resource_grants (
                id, person_group_id, grantee_user_id, role,
                can_download, can_upload, can_comment, can_see_exif, can_see_people, granted_by_id
             ) VALUES ($1, $2, $3, $4, true, false, false, true, true, $5)
             ON CONFLICT (person_group_id, granted_by_id, grantee_user_id)
                WHERE person_group_id IS NOT NULL AND grantee_user_id IS NOT NULL
             DO UPDATE SET role = EXCLUDED.role
             RETURNING id, album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id,
                       grantee_user_id, grantee_group_id, role,
                       can_download, can_upload, can_comment, can_see_exif, can_see_people,
                       granted_by_id, expires_at, created_at, updated_at",
        )
        .bind(grant_id.into_inner())
        .bind(pg_id)
        .bind(grantee)
        .bind(role.as_str())
        .bind(caller)
        .fetch_one(tx.as_conn())
        .await?;

        // Auto-create recipient person_profiles row, scrubbing any locked face reference
        let sharer_profile = sqlx::query(
            "SELECT pp.name, pp.birth_date, pp.thumbnail_path,
                    CASE WHEN af.asset_visibility <> 'locked' THEN pp.face_asset_id ELSE NULL END AS safe_face_id
               FROM person_profiles pp
               LEFT JOIN asset_faces af ON af.id = pp.face_asset_id
              WHERE pp.person_group_id = $1 AND pp.owner_id = $2",
        )
        .bind(pg_id)
        .bind(caller)
        .fetch_optional(tx.as_conn())
        .await?;

        let (name, birth_date, thumb, face_id): (
            String,
            Option<NaiveDate>,
            String,
            Option<Uuid>,
        ) = match sharer_profile {
            Some(r) => {
                let fid: Option<Uuid> = r.get("safe_face_id");
                let tp: String = if fid.is_some() {
                    r.get("thumbnail_path")
                } else {
                    String::new()
                };
                (r.get("name"), r.get("birth_date"), tp, fid)
            }
            None => (String::new(), None, String::new(), None),
        };

        sqlx::query(
            "INSERT INTO person_profiles (owner_id, person_group_id, cluster_group_id, name, birth_date, thumbnail_path, face_asset_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7)
             ON CONFLICT (owner_id, person_group_id) DO NOTHING",
        )
        .bind(grantee)
        .bind(pg_id)
        .bind(pg_cg)
        .bind(name)
        .bind(birth_date)
        .bind(thumb)
        .bind(face_id)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(grant_dto_from_row(&grant_row))
    }
}

fn person_dto_from_row(row: &sqlx::postgres::PgRow) -> PersonResponseDto {
    PersonResponseDto {
        id: PersonGroupId::from_uuid(row.get("person_group_id")),
        name: row.get("name"),
        birth_date: row.get("birth_date"),
        thumbnail_path: row.get("thumbnail_path"),
        is_hidden: row.get("is_hidden"),
        is_favorite: row.get("is_favorite"),
        color: row.get("color"),
        updated_at: row.get("updated_at"),
    }
}
