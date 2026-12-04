use crate::access::UnifiedAccessEvaluator;
use crate::grants::{apply_set_difference_revocations, collect_grant_recipients};
use chrono::{DateTime, Utc};
use immich_core::{
    AccessEvaluator, AlbumId, AlbumResponseDto, AlbumUserResponseDto, AlbumUserRole, ApiError,
    ApiResult, AssetExifDto, AssetId, AssetOrder, AssetResponseDto, AssetStatus, AssetType,
    AssetVisibility, Clock, ClusterGroupId, GrantRole, LibraryId, Permission, Principal,
    ResourceKind, StackId, SystemClock, UserAvatarColor, UserGroupId, UserId, UserResponseDto,
    UserStatus, format_duration_ms,
};
use immich_db::{record_revocation, Db};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumUserItem {
    pub user_id: UserId,
    pub role: GrantRole,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumGroupItem {
    pub group_id: UserGroupId,
    pub role: GrantRole,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateAlbumRequest {
    pub album_name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub asset_ids: Vec<AssetId>,
    #[serde(default)]
    pub album_users: Vec<AddAlbumUserItem>,
    pub is_activity_enabled: Option<bool>,
    pub order: Option<AssetOrder>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAlbumRequest {
    pub album_name: Option<String>,
    pub description: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub album_thumbnail_asset_id: Option<Option<AssetId>>,
    pub is_activity_enabled: Option<bool>,
    pub order: Option<AssetOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlbumDetailDto {
    #[serde(flatten)]
    pub album: AlbumResponseDto,
    pub album_users: Vec<AlbumUserResponseDto>,
    pub assets: Vec<AssetResponseDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlbumAssetResultItem {
    pub id: AssetId,
    pub success: bool,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlbumStatisticsDto {
    pub owned: i64,
    pub shared: i64,
    pub not_shared: i64,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct AlbumService {
    db: Db,
    access: UnifiedAccessEvaluator,
    clock: Arc<dyn Clock>,
}

impl AlbumService {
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

    pub async fn create_album(
        &self,
        principal: &Principal,
        req: CreateAlbumRequest,
    ) -> ApiResult<AlbumDetailDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create albums".into(),
            ));
        }
        let name = if req.album_name.trim().is_empty() {
            "Untitled Album".to_string()
        } else {
            req.album_name.trim().to_string()
        };
        let is_activity_enabled = req.is_activity_enabled.unwrap_or(true);
        let order_str = match req.order.unwrap_or(AssetOrder::Desc) {
            AssetOrder::Asc => "asc",
            AssetOrder::Desc => "desc",
        };
        let owner_id = principal.user_id.into_inner();

        // Check readability & non-locked invariant of requested initial assets BEFORE insert
        let valid_asset_ids: Vec<Uuid> = if !req.asset_ids.is_empty() {
            let raw: Vec<Uuid> = req.asset_ids.iter().map(|a| a.into_inner()).collect();
            let allowed = self
                .access
                .allowed_ids(principal, ResourceKind::Asset, Permission::AssetRead, &raw)
                .await?;
            let unlocked: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM assets
                  WHERE id = ANY($1) AND status NOT IN ('partial','deleted') AND visibility <> 'locked'",
            )
            .bind(&raw)
            .fetch_all(self.db.pool())
            .await?;
            let unlocked_set: HashSet<Uuid> = unlocked.into_iter().collect();
            raw.into_iter()
                .filter(|id| allowed.contains(id) && unlocked_set.contains(id))
                .collect()
        } else {
            Vec::new()
        };

        let mut tx = self.db.begin().await?;
        let album_id = AlbumId::new();
        let thumb = valid_asset_ids.first().copied();

        sqlx::query(
            "INSERT INTO albums (id, owner_id, album_name, description, album_thumbnail_asset_id, is_activity_enabled, asset_order)
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
        )
        .bind(album_id.into_inner())
        .bind(owner_id)
        .bind(&name)
        .bind(&req.description)
        .bind(thumb)
        .bind(is_activity_enabled)
        .bind(order_str)
        .execute(tx.as_conn())
        .await?;

        if !valid_asset_ids.is_empty() {
            sqlx::query(
                "INSERT INTO album_assets (album_id, asset_id, added_by_user_id)
                 SELECT $1, aid, $3 FROM UNNEST($2::uuid[]) AS aid
                 ON CONFLICT (album_id, asset_id) DO NOTHING",
            )
            .bind(album_id.into_inner())
            .bind(&valid_asset_ids)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;
        }

        for au in &req.album_users {
            if au.user_id == principal.user_id {
                continue;
            }
            let can_upload = matches!(au.role, GrantRole::Editor | GrantRole::Contributor);
            sqlx::query(
                "INSERT INTO resource_grants (album_id, grantee_user_id, role, can_download, can_upload, can_comment, granted_by_id)
                 VALUES ($1, $2, $3, true, $4, true, $5)
                 ON CONFLICT DO NOTHING",
            )
            .bind(album_id.into_inner())
            .bind(au.user_id.into_inner())
            .bind(au.role.as_str())
            .bind(can_upload)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        self.get_album(principal, album_id, false).await
    }

    pub async fn get_album(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        without_assets: bool,
    ) -> ApiResult<AlbumDetailDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumRead,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("album not found or no access".into()));
        }

        let row = sqlx::query(
            "SELECT a.id, a.owner_id, a.album_name, a.description, a.album_thumbnail_asset_id,
                    a.is_activity_enabled, a.asset_order, a.created_at, a.updated_at,
                    (
                        SELECT COUNT(*) FROM album_assets aa
                        JOIN assets ast ON ast.id = aa.asset_id
                        WHERE aa.album_id = a.id AND ast.status NOT IN ('partial','deleted') AND ast.visibility <> 'locked'
                    ) AS asset_count,
                    (
                        (SELECT COUNT(*) FROM v_album_users vau WHERE vau.album_id = a.id AND vau.role <> 'owner') > 0
                        OR EXISTS(SELECT 1 FROM shared_links sl WHERE sl.album_id = a.id)
                    ) AS shared
               FROM albums a
              WHERE a.id = $1 AND a.deleted_at IS NULL",
        )
        .bind(album_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("album not found".into()));
        };

        let album = album_dto_from_row(&row);

        // Fetch effective album users from v_album_users (deduped by highest role)
        let user_rows = sqlx::query(
            "SELECT DISTINCT ON (u.id)
                    u.id, u.email, u.name, u.profile_image_path, u.avatar_color,
                    u.profile_changed_at, u.is_admin, u.should_change_password, u.status,
                    u.storage_label, u.quota_size_in_bytes, u.quota_usage_in_bytes,
                    u.cluster_group_id, u.created_at, u.updated_at, u.deleted_at,
                    vau.role AS album_role
               FROM v_album_users vau
               JOIN users u ON u.id = vau.user_id
              WHERE vau.album_id = $1 AND u.deleted_at IS NULL
              ORDER BY u.id, CASE vau.role WHEN 'owner' THEN 0 WHEN 'editor' THEN 1 ELSE 2 END ASC",
        )
        .bind(album_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let album_users: Vec<AlbumUserResponseDto> = user_rows
            .iter()
            .map(|r| {
                let role_str: String = r.get("album_role");
                let role = match role_str.as_str() {
                    "owner" => AlbumUserRole::Owner,
                    "editor" => AlbumUserRole::Editor,
                    _ => AlbumUserRole::Viewer,
                };
                AlbumUserResponseDto {
                    user: user_dto_from_row(r),
                    role,
                }
            })
            .collect();

        let assets = if without_assets {
            Vec::new()
        } else {
            let show_exif = if principal.is_shared_link() {
                principal.show_exif()
            } else if album.owner_id == principal.user_id {
                true
            } else {
                // Non-owner authenticated grantee: honor resource_grants.can_see_exif
                sqlx::query_scalar::<_, bool>(
                    "SELECT COALESCE(BOOL_OR(rg.can_see_exif), false)
                       FROM resource_grants rg
                      WHERE rg.album_id = $1
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )",
                )
                .bind(album_id.into_inner())
                .bind(principal.user_id.into_inner())
                .bind(self.clock.now())
                .fetch_one(self.db.pool())
                .await?
            };
            let order_sql = if album.order == AssetOrder::Asc {
                "ASC"
            } else {
                "DESC"
            };
            let sql = format!(
                "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                        e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                        e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                        e.rating, e.time_zone
                   FROM album_assets aa
                   JOIN assets a ON a.id = aa.asset_id
                   LEFT JOIN asset_exif e ON e.asset_id = a.id
                  WHERE aa.album_id = $1
                    AND a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                  ORDER BY a.file_created_at {order_sql}, a.id {order_sql}"
            );
            let asset_rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                .bind(album_id.into_inner())
                .fetch_all(self.db.pool())
                .await?;
            asset_rows
                .iter()
                .map(|r| asset_dto_from_row(r, show_exif))
                .collect()
        };

        Ok(AlbumDetailDto {
            album,
            album_users,
            assets,
        })
    }

    pub async fn list_albums(
        &self,
        principal: &Principal,
        asset_id: Option<AssetId>,
        shared: Option<bool>,
    ) -> ApiResult<Vec<AlbumResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list albums".into(),
            ));
        }

        let uid = principal.user_id.into_inner();
        let rows = sqlx::query(
            "SELECT DISTINCT a.id, a.owner_id, a.album_name, a.description, a.album_thumbnail_asset_id,
                    a.is_activity_enabled, a.asset_order, a.created_at, a.updated_at,
                    (
                        SELECT COUNT(*) FROM album_assets aa
                        JOIN assets ast ON ast.id = aa.asset_id
                        WHERE aa.album_id = a.id AND ast.status NOT IN ('partial','deleted') AND ast.visibility <> 'locked'
                    ) AS asset_count,
                    (
                        (SELECT COUNT(DISTINCT v2.user_id) FROM v_album_users v2 WHERE v2.album_id = a.id AND v2.role <> 'owner') > 0
                        OR EXISTS(SELECT 1 FROM shared_links sl WHERE sl.album_id = a.id)
                    ) AS shared
               FROM v_album_users vau
               JOIN albums a ON a.id = vau.album_id
              WHERE vau.user_id = $1
                AND a.deleted_at IS NULL
                AND ($2::uuid IS NULL OR EXISTS(SELECT 1 FROM album_assets aa2 WHERE aa2.album_id = a.id AND aa2.asset_id = $2))
              ORDER BY a.created_at DESC",
        )
        .bind(uid)
        .bind(asset_id.map(|a| a.into_inner()))
        .fetch_all(self.db.pool())
        .await?;

        let mut albums: Vec<AlbumResponseDto> = rows.iter().map(album_dto_from_row).collect();
        if let Some(filter_shared) = shared {
            albums.retain(|al| al.shared == filter_shared);
        }
        Ok(albums)
    }

    pub async fn update_album(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        req: UpdateAlbumRequest,
    ) -> ApiResult<AlbumResponseDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumUpdate,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden("no write access to album".into()));
        }

        let mut tx = self.db.begin().await?;
        let existing = sqlx::query(
            "SELECT album_name, description, album_thumbnail_asset_id, is_activity_enabled, asset_order
               FROM albums
              WHERE id = $1 AND deleted_at IS NULL
              FOR UPDATE",
        )
        .bind(album_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("album not found".into()));
        };

        let album_name = match req.album_name {
            Some(n) if !n.trim().is_empty() => n.trim().to_string(),
            Some(_) => return Err(ApiError::BadRequest("album name cannot be empty".into())),
            None => row.get("album_name"),
        };
        let description: String = req.description.unwrap_or_else(|| row.get("description"));
        let is_activity_enabled: bool = req
            .is_activity_enabled
            .unwrap_or_else(|| row.get("is_activity_enabled"));
        let asset_order: String = match req.order {
            Some(AssetOrder::Asc) => "asc".to_string(),
            Some(AssetOrder::Desc) => "desc".to_string(),
            None => row.get("asset_order"),
        };
        let thumb: Option<Uuid> = match req.album_thumbnail_asset_id {
            Some(Some(aid)) => {
                let valid: bool = sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM album_assets aa
                        JOIN assets a ON a.id = aa.asset_id
                        WHERE aa.album_id = $1 AND aa.asset_id = $2
                          AND a.status NOT IN ('partial','deleted') AND a.visibility <> 'locked'
                    )",
                )
                .bind(album_id.into_inner())
                .bind(aid.into_inner())
                .fetch_one(tx.as_conn())
                .await?;
                if !valid {
                    return Err(ApiError::BadRequest(
                        "thumbnail asset must be an unlocked member of this album".into(),
                    ));
                }
                Some(aid.into_inner())
            }
            Some(None) => None,
            None => row.get("album_thumbnail_asset_id"),
        };

        sqlx::query(
            "UPDATE albums
                SET album_name = $2,
                    description = $3,
                    album_thumbnail_asset_id = $4,
                    is_activity_enabled = $5,
                    asset_order = $6
              WHERE id = $1",
        )
        .bind(album_id.into_inner())
        .bind(album_name)
        .bind(description)
        .bind(thumb)
        .bind(is_activity_enabled)
        .bind(asset_order)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(self.get_album(principal, album_id, true).await?.album)
    }

    pub async fn delete_album(&self, principal: &Principal, album_id: AlbumId) -> ApiResult<()> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumDelete,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden("only album owner can delete album".into()));
        }

        let mut tx = self.db.begin().await?;
        let recipients: Vec<Uuid> = sqlx::query_scalar(
            "SELECT DISTINCT user_id FROM v_album_users WHERE album_id = $1 AND role <> 'owner'",
        )
        .bind(album_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        let res = sqlx::query("DELETE FROM albums WHERE id = $1 AND owner_id = $2")
            .bind(album_id.into_inner())
            .bind(principal.user_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("album not found".into()));
        }

        for uid in recipients {
            record_revocation(
                &mut tx,
                "AlbumDeleteV1",
                album_id.into_inner(),
                Some(uid),
                Some(uid),
                None,
                None,
            )
            .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn add_assets(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AlbumAssetResultItem>> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumAssetCreate,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden(
                "no permission to add assets to this album".into(),
            ));
        }
        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }

        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        // Require AssetShare (owner-only) so album editors cannot re-share other users' assets into their own albums
        let readable = self
            .access
            .allowed_ids(principal, ResourceKind::Asset, Permission::AssetShare, &raw_ids)
            .await?;

        let unlocked: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM assets WHERE id = ANY($1) AND status NOT IN ('partial','deleted') AND visibility <> 'locked'",
        )
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?
        .into_iter()
        .collect();

        let existing_in_album: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
            "SELECT asset_id FROM album_assets WHERE album_id = $1 AND asset_id = ANY($2)",
        )
        .bind(album_id.into_inner())
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?
        .into_iter()
        .collect();

        let mut to_insert = Vec::new();
        let mut results = Vec::with_capacity(asset_ids.len());
        for &aid in asset_ids {
            let u = aid.into_inner();
            if !readable.contains(&u) || !unlocked.contains(&u) {
                results.push(AlbumAssetResultItem {
                    id: aid,
                    success: false,
                    error: Some("not_found".into()),
                });
            } else if existing_in_album.contains(&u) {
                results.push(AlbumAssetResultItem {
                    id: aid,
                    success: false,
                    error: Some("duplicate".into()),
                });
            } else {
                to_insert.push(u);
                results.push(AlbumAssetResultItem {
                    id: aid,
                    success: true,
                    error: None,
                });
            }
        }

        if !to_insert.is_empty() {
            let mut tx = self.db.begin().await?;
            sqlx::query(
                "INSERT INTO album_assets (album_id, asset_id, added_by_user_id)
                 SELECT $1, aid, $3 FROM UNNEST($2::uuid[]) AS aid
                 ON CONFLICT (album_id, asset_id) DO NOTHING",
            )
            .bind(album_id.into_inner())
            .bind(&to_insert)
            .bind(principal.user_id.into_inner())
            .execute(tx.as_conn())
            .await?;

            sqlx::query(
                "UPDATE albums
                    SET album_thumbnail_asset_id = $2
                  WHERE id = $1 AND album_thumbnail_asset_id IS NULL",
            )
            .bind(album_id.into_inner())
            .bind(to_insert[0])
            .execute(tx.as_conn())
            .await?;

            tx.commit().await?;
        }

        Ok(results)
    }

    pub async fn remove_assets(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AlbumAssetResultItem>> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumAssetDelete,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden(
                "no permission to remove assets from this album".into(),
            ));
        }
        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }

        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        let mut tx = self.db.begin().await?;

        let deleted: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
            "DELETE FROM album_assets WHERE album_id = $1 AND asset_id = ANY($2) RETURNING asset_id",
        )
        .bind(album_id.into_inner())
        .bind(&raw_ids)
        .fetch_all(tx.as_conn())
        .await?
        .into_iter()
        .collect();

        sqlx::query(
            "UPDATE albums
                SET album_thumbnail_asset_id = (
                    SELECT aa.asset_id FROM album_assets aa WHERE aa.album_id = $1 LIMIT 1
                )
              WHERE id = $1 AND album_thumbnail_asset_id = ANY($2)",
        )
        .bind(album_id.into_inner())
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        Ok(asset_ids
            .iter()
            .map(|&aid| {
                let ok = deleted.contains(&aid.into_inner());
                AlbumAssetResultItem {
                    id: aid,
                    success: ok,
                    error: if ok { None } else { Some("not_found".into()) },
                }
            })
            .collect())
    }

    pub async fn add_users(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        users: &[AddAlbumUserItem],
    ) -> ApiResult<AlbumDetailDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumUserCreate,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden("only album owner can add users".into()));
        }

        let mut tx = self.db.begin().await?;
        let owner_id: Option<Uuid> = sqlx::query_scalar(
            "SELECT owner_id FROM albums WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(album_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;
        let Some(owner_id) = owner_id else {
            return Err(ApiError::NotFound("album not found".into()));
        };

        for item in users {
            if item.user_id.into_inner() == owner_id {
                continue;
            }
            let can_upload = matches!(item.role, GrantRole::Editor | GrantRole::Contributor);
            sqlx::query(
                "INSERT INTO resource_grants (album_id, grantee_user_id, role, can_download, can_upload, can_comment, granted_by_id)
                 VALUES ($1, $2, $3, true, $4, true, $5)
                 ON CONFLICT (album_id, grantee_user_id) WHERE album_id IS NOT NULL AND grantee_user_id IS NOT NULL
                 DO UPDATE SET role = EXCLUDED.role, can_upload = EXCLUDED.can_upload",
            )
            .bind(album_id.into_inner())
            .bind(item.user_id.into_inner())
            .bind(item.role.as_str())
            .bind(can_upload)
            .bind(principal.user_id.into_inner())
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        self.get_album(principal, album_id, false).await
    }

    pub async fn add_user_groups(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        groups: &[AddAlbumGroupItem],
    ) -> ApiResult<AlbumDetailDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumUserCreate,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden(
                "only album owner can add user groups".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        for item in groups {
            let exists: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM user_groups WHERE id = $1 AND deleted_at IS NULL)",
            )
            .bind(item.group_id.into_inner())
            .fetch_one(tx.as_conn())
            .await?;
            if !exists {
                return Err(ApiError::NotFound("user group not found".into()));
            }
            let can_upload = matches!(item.role, GrantRole::Editor | GrantRole::Contributor);
            sqlx::query(
                "INSERT INTO resource_grants (album_id, grantee_group_id, role, can_download, can_upload, can_comment, granted_by_id)
                 VALUES ($1, $2, $3, true, $4, true, $5)
                 ON CONFLICT (album_id, grantee_group_id) WHERE album_id IS NOT NULL AND grantee_group_id IS NOT NULL
                 DO UPDATE SET role = EXCLUDED.role, can_upload = EXCLUDED.can_upload",
            )
            .bind(album_id.into_inner())
            .bind(item.group_id.into_inner())
            .bind(item.role.as_str())
            .bind(can_upload)
            .bind(principal.user_id.into_inner())
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        self.get_album(principal, album_id, false).await
    }

    pub async fn update_user_role(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        user_id: UserId,
        role: GrantRole,
    ) -> ApiResult<()> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::Album,
                Permission::AlbumUserUpdate,
                album_id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden(
                "only album owner can update user roles".into(),
            ));
        }

        let can_upload = matches!(role, GrantRole::Editor | GrantRole::Contributor);
        let res = sqlx::query(
            "UPDATE resource_grants
                SET role = $3, can_upload = $4
              WHERE album_id = $1 AND grantee_user_id = $2",
        )
        .bind(album_id.into_inner())
        .bind(user_id.into_inner())
        .bind(role.as_str())
        .bind(can_upload)
        .execute(self.db.pool())
        .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("album user grant not found".into()));
        }
        Ok(())
    }

    pub async fn remove_user(
        &self,
        principal: &Principal,
        album_id: AlbumId,
        user_id: UserId,
    ) -> ApiResult<()> {
        let is_self = principal.user_id == user_id && !principal.is_shared_link();
        if !is_self {
            let allowed = self
                .access
                .check_access(
                    principal,
                    ResourceKind::Album,
                    Permission::AlbumUserDelete,
                    album_id.into_inner(),
                )
                .await?;
            if !allowed {
                return Err(ApiError::Forbidden(
                    "only album owner or the user themselves can remove user from album".into(),
                ));
            }
        }

        let now = self.clock.now();
        let mut tx = self.db.begin().await?;
        let deleted = sqlx::query(
            "DELETE FROM resource_grants
              WHERE album_id = $1 AND grantee_user_id = $2
             RETURNING grantee_user_id",
        )
        .bind(album_id.into_inner())
        .bind(user_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        if deleted.is_none() {
            return Err(ApiError::NotFound("album user grant not found".into()));
        }

        let recipients = collect_grant_recipients(&mut tx, Some(user_id.into_inner()), None).await?;
        apply_set_difference_revocations(
            &mut tx,
            now,
            ResourceKind::Album,
            album_id.into_inner(),
            &recipients,
            true,
        )
        .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn get_statistics(&self, principal: &Principal) -> ApiResult<AlbumStatisticsDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot read album statistics".into(),
            ));
        }

        let uid = principal.user_id.into_inner();
        let row = sqlx::query(
            "SELECT
                COUNT(*) FILTER (WHERE a.owner_id = $1) AS owned,
                COUNT(*) FILTER (
                    WHERE (
                        SELECT COUNT(DISTINCT v2.user_id) FROM v_album_users v2 WHERE v2.album_id = a.id AND v2.role <> 'owner'
                    ) > 0
                    OR EXISTS(SELECT 1 FROM shared_links sl WHERE sl.album_id = a.id)
                ) AS shared,
                COUNT(*) FILTER (
                    WHERE a.owner_id = $1
                      AND (SELECT COUNT(DISTINCT v2.user_id) FROM v_album_users v2 WHERE v2.album_id = a.id AND v2.role <> 'owner') = 0
                      AND NOT EXISTS(SELECT 1 FROM shared_links sl WHERE sl.album_id = a.id)
                ) AS not_shared
               FROM albums a
              WHERE a.deleted_at IS NULL
                AND a.id IN (SELECT album_id FROM v_album_users WHERE user_id = $1)",
        )
        .bind(uid)
        .fetch_one(self.db.pool())
        .await?;

        Ok(AlbumStatisticsDto {
            owned: row.get("owned"),
            shared: row.get("shared"),
            not_shared: row.get("not_shared"),
        })
    }
}

fn album_dto_from_row(row: &sqlx::postgres::PgRow) -> AlbumResponseDto {
    let order_str: String = row.get("asset_order");
    let order = if order_str == "asc" {
        AssetOrder::Asc
    } else {
        AssetOrder::Desc
    };
    AlbumResponseDto {
        id: AlbumId::from_uuid(row.get("id")),
        owner_id: UserId::from_uuid(row.get("owner_id")),
        album_name: row.get("album_name"),
        description: row.get("description"),
        album_thumbnail_asset_id: row
            .get::<Option<Uuid>, _>("album_thumbnail_asset_id")
            .map(AssetId::from_uuid),
        is_activity_enabled: row.get("is_activity_enabled"),
        order,
        asset_count: row.get("asset_count"),
        shared: row.get("shared"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

pub(crate) fn user_dto_from_row(row: &sqlx::postgres::PgRow) -> UserResponseDto {
    let status_str: String = row.get("status");
    let status = match status_str.as_str() {
        "removing" => UserStatus::Removing,
        "deleted" => UserStatus::Deleted,
        _ => UserStatus::Active,
    };
    let color: Option<String> = row.get("avatar_color");
    let avatar_color = match color.as_deref() {
        Some("primary") => Some(UserAvatarColor::Primary),
        Some("pink") => Some(UserAvatarColor::Pink),
        Some("red") => Some(UserAvatarColor::Red),
        Some("yellow") => Some(UserAvatarColor::Yellow),
        Some("blue") => Some(UserAvatarColor::Blue),
        Some("green") => Some(UserAvatarColor::Green),
        Some("purple") => Some(UserAvatarColor::Purple),
        Some("orange") => Some(UserAvatarColor::Orange),
        Some("gray") => Some(UserAvatarColor::Gray),
        Some("amber") => Some(UserAvatarColor::Amber),
        _ => None,
    };
    UserResponseDto {
        id: UserId::from_uuid(row.get("id")),
        email: row.get("email"),
        name: row.get("name"),
        profile_image_path: row.get("profile_image_path"),
        avatar_color,
        profile_changed_at: row.get("profile_changed_at"),
        is_admin: row.get("is_admin"),
        should_change_password: row.get("should_change_password"),
        status,
        storage_label: row.get("storage_label"),
        quota_size_in_bytes: row.get("quota_size_in_bytes"),
        quota_usage_in_bytes: row.get("quota_usage_in_bytes"),
        cluster_group_id: ClusterGroupId::from_uuid(row.get("cluster_group_id")),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        deleted_at: row.get("deleted_at"),
    }
}

pub(crate) fn asset_dto_from_row(row: &sqlx::postgres::PgRow, show_exif: bool) -> AssetResponseDto {
    let type_str: String = row.get("type");
    let asset_type = AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other);
    let status_str: String = row.get("status");
    let status = match status_str.as_str() {
        "partial" => AssetStatus::Partial,
        "trashed" => AssetStatus::Trashed,
        "deleted" => AssetStatus::Deleted,
        _ => AssetStatus::Active,
    };
    let vis_str: String = row.get("visibility");
    let visibility = match vis_str.as_str() {
        "archive" => AssetVisibility::Archive,
        "hidden" => AssetVisibility::Hidden,
        "locked" => AssetVisibility::Locked,
        _ => AssetVisibility::Timeline,
    };
    let checksum_bytes: Vec<u8> = row.get("checksum_sha1");
    let thumbhash_bytes: Option<Vec<u8>> = row.get("thumbhash");
    let duration_ms: Option<i32> = row.get("duration_ms");
    let deleted_at: Option<DateTime<Utc>> = row.get("deleted_at");

    let exif_info = if show_exif {
        let exif_desc: Option<String> = row.get("exif_description");
        exif_desc.map(|description| AssetExifDto {
            make: row.get("make"),
            model: row.get("model"),
            lens_model: row.get("lens_model"),
            exif_image_width: row.get("exif_image_width"),
            exif_image_height: row.get("exif_image_height"),
            file_size_in_byte: row.get("exif_file_size"),
            orientation: row.get("orientation"),
            date_time_original: row.get("date_time_original"),
            modify_date: row.get("modify_date"),
            f_number: row.get("f_number"),
            focal_length: row.get("focal_length"),
            iso: row.get("iso"),
            exposure_time: row.get("exposure_time"),
            latitude: row.get("latitude"),
            longitude: row.get("longitude"),
            city: row.get("city"),
            state: row.get("state"),
            country: row.get("country"),
            description,
            rating: row.get("rating"),
            time_zone: row.get("time_zone"),
        })
    } else {
        None
    };

    AssetResponseDto {
        id: AssetId::from_uuid(row.get("id")),
        owner_id: UserId::from_uuid(row.get("owner_id")),
        library_id: row
            .get::<Option<Uuid>, _>("library_id")
            .map(LibraryId::from_uuid),
        stack_id: row
            .get::<Option<Uuid>, _>("stack_id")
            .map(StackId::from_uuid),
        duplicate_id: row.get("duplicate_id"),
        live_photo_video_id: row
            .get::<Option<Uuid>, _>("live_photo_video_id")
            .map(AssetId::from_uuid),
        asset_type,
        status,
        visibility,
        original_path: row.get("original_path"),
        original_file_name: row.get("original_file_name"),
        device_asset_id: row.get("device_asset_id"),
        device_id: row.get("device_id"),
        checksum: hex::encode(checksum_bytes),
        is_favorite: row.get("is_favorite"),
        is_offline: row.get("is_offline"),
        is_trashed: status == AssetStatus::Trashed || deleted_at.is_some(),
        is_edited: row.get("is_edited"),
        thumbhash: thumbhash_bytes.map(hex::encode),
        duration: format_duration_ms(duration_ms),
        width: row.get("width"),
        height: row.get("height"),
        file_created_at: row.get("file_created_at"),
        file_modified_at: row.get("file_modified_at"),
        local_date_time: row.get("local_date_time"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        exif_info,
    }
}
