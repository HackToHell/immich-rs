use crate::dto::{deserialize_double_option, parse_user_id_or_me, BulkAssetIdStatusDto, BulkIdsBody};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{
    AccessEvaluator, AlbumId, AlbumResponseDto, AlbumUserResponseDto, ApiError, AssetId,
    AssetOrder, AssetResponseDto, GrantId, GrantRole, Permission, ResourceKind, UserGroupId,
    UserId,
};
use immich_sharing::{
    AddAlbumGroupItem, AddAlbumUserItem, AlbumDetailDto, AlbumService, AlbumStatisticsDto,
    CreateAlbumRequest, GrantService, UnifiedAccessEvaluator, UpdateAlbumRequest,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListAlbumsQuery {
    pub asset_id: Option<AssetId>,
    pub shared: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct GetAlbumQuery {
    pub without_assets: Option<bool>,
    pub key: Option<String>,
    pub slug: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumUserBody {
    pub user_id: UserId,
    pub role: GrantRole,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumGroupBody {
    pub group_id: UserGroupId,
    pub role: GrantRole,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateAlbumBody {
    pub album_name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub asset_ids: Vec<AssetId>,
    #[serde(default)]
    pub album_users: Vec<AddAlbumUserBody>,
    pub is_activity_enabled: Option<bool>,
    pub order: Option<AssetOrder>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAlbumBody {
    pub album_name: Option<String>,
    pub description: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<AssetId>, nullable = true)]
    pub album_thumbnail_asset_id: Option<Option<AssetId>>,
    pub is_activity_enabled: Option<bool>,
    pub order: Option<AssetOrder>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumDetailResponse {
    #[serde(flatten)]
    pub album: AlbumResponseDto,
    pub album_users: Vec<AlbumUserResponseDto>,
    pub assets: Vec<AssetResponseDto>,
}

impl From<AlbumDetailDto> for AlbumDetailResponse {
    fn from(d: AlbumDetailDto) -> Self {
        Self {
            album: d.album,
            album_users: d.album_users,
            assets: d.assets,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumStatisticsResponse {
    pub owned: i64,
    pub shared: i64,
    pub not_shared: i64,
}

impl From<AlbumStatisticsDto> for AlbumStatisticsResponse {
    fn from(s: AlbumStatisticsDto) -> Self {
        Self {
            owned: s.owned,
            shared: s.shared,
            not_shared: s.not_shared,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAssetsToAlbumsBody {
    pub album_ids: Vec<AlbumId>,
    pub asset_ids: Vec<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumBulkAssetResultItem {
    pub album_id: AlbumId,
    pub asset_id: AssetId,
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAssetsToAlbumsResponse {
    pub success: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub results: Vec<AlbumBulkAssetResultItem>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumUsersBody {
    pub album_users: Vec<AddAlbumUserBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateAlbumUserBody {
    pub role: GrantRole,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AddAlbumGroupsBody {
    #[serde(alias = "albumGroups")]
    pub groups: Vec<AddAlbumGroupBody>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlbumMapMarkerDto {
    pub id: AssetId,
    pub lat: f64,
    pub lon: f64,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_albums, create_album))
        .routes(routes!(get_album_statistics))
        .routes(routes!(add_assets_to_albums))
        .routes(routes!(get_album, update_album, delete_album))
        .routes(routes!(add_assets_to_album, remove_assets_from_album))
        .routes(routes!(add_users_to_album))
        .routes(routes!(update_album_user, remove_user_from_album))
        .routes(routes!(get_album_map_markers))
        .routes(routes!(add_groups_to_album))
        .routes(routes!(remove_group_from_album))
}

#[utoipa::path(
    get,
    path = "/albums",
    tag = "Albums",
    params(ListAlbumsQuery),
    responses((status = 200, description = "List albums", body = [AlbumResponseDto]))
)]
pub async fn list_albums(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<ListAlbumsQuery>,
) -> HttpResult<Json<Vec<AlbumResponseDto>>> {
    require_permission(&principal, Permission::AlbumRead)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let albums = svc
        .list_albums(&principal, query.asset_id, query.shared)
        .await?;
    Ok(Json(albums))
}

#[utoipa::path(
    post,
    path = "/albums",
    tag = "Albums",
    request_body = CreateAlbumBody,
    responses((status = 201, description = "Create album", body = AlbumDetailResponse))
)]
pub async fn create_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateAlbumBody>,
) -> HttpResult<(StatusCode, Json<AlbumDetailResponse>)> {
    require_permission(&principal, Permission::AlbumCreate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateAlbumRequest {
        album_name: body.album_name,
        description: body.description,
        asset_ids: body.asset_ids,
        album_users: body
            .album_users
            .into_iter()
            .map(|u| AddAlbumUserItem {
                user_id: u.user_id,
                role: u.role,
            })
            .collect(),
        is_activity_enabled: body.is_activity_enabled,
        order: body.order,
    };
    let detail = svc.create_album(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(detail.into())))
}

#[utoipa::path(
    get,
    path = "/albums/statistics",
    tag = "Albums",
    responses((status = 200, description = "Get album statistics", body = AlbumStatisticsResponse))
)]
pub async fn get_album_statistics(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<AlbumStatisticsResponse>> {
    require_permission(&principal, Permission::AlbumStatistics)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let stats = svc.get_statistics(&principal).await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    get,
    path = "/albums/{id}",
    tag = "Albums",
    params(
        ("id" = AlbumId, Path, description = "Album ID"),
        GetAlbumQuery
    ),
    responses((status = 200, description = "Get album detail", body = AlbumDetailResponse))
)]
pub async fn get_album(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AlbumId>,
    Query(query): Query<GetAlbumQuery>,
) -> HttpResult<Json<AlbumDetailResponse>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::AlbumRead)?;
    }
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let detail = svc
        .get_album(&principal, id, query.without_assets.unwrap_or(false))
        .await?;
    Ok(Json(detail.into()))
}

#[utoipa::path(
    patch,
    path = "/albums/{id}",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    request_body = UpdateAlbumBody,
    responses((status = 200, description = "Update album", body = AlbumResponseDto))
)]
pub async fn update_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
    Json(body): Json<UpdateAlbumBody>,
) -> HttpResult<Json<AlbumResponseDto>> {
    require_permission(&principal, Permission::AlbumUpdate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let req = UpdateAlbumRequest {
        album_name: body.album_name,
        description: body.description,
        album_thumbnail_asset_id: body.album_thumbnail_asset_id,
        is_activity_enabled: body.is_activity_enabled,
        order: body.order,
    };
    let updated = svc.update_album(&principal, id, req).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/albums/{id}",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    responses((status = 204, description = "Delete album"))
)]
pub async fn delete_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::AlbumDelete)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete_album(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/albums/assets",
    tag = "Albums",
    request_body = AddAssetsToAlbumsBody,
    responses((status = 200, description = "Add assets to multiple albums", body = AddAssetsToAlbumsResponse))
)]
pub async fn add_assets_to_albums(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<AddAssetsToAlbumsBody>,
) -> HttpResult<Json<AddAssetsToAlbumsResponse>> {
    require_permission(&principal, Permission::AlbumAssetCreate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let mut results = Vec::new();
    let mut all_ok = true;
    let mut first_error = None;

    for album_id in body.album_ids {
        let items = svc.add_assets(&principal, album_id, &body.asset_ids).await?;
        for item in items {
            if !item.success {
                all_ok = false;
                if first_error.is_none() {
                    first_error = item.error.clone();
                }
            }
            results.push(AlbumBulkAssetResultItem {
                album_id,
                asset_id: item.id,
                success: item.success,
                error: item.error,
            });
        }
    }

    Ok(Json(AddAssetsToAlbumsResponse {
        success: all_ok,
        error: first_error,
        results,
    }))
}

#[utoipa::path(
    put,
    path = "/albums/{id}/assets",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Add assets to album", body = [BulkAssetIdStatusDto]))
)]
pub async fn add_assets_to_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<BulkAssetIdStatusDto>>> {
    require_permission(&principal, Permission::AlbumAssetCreate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let res = svc.add_assets(&principal, id, &body.ids).await?;
    Ok(Json(
        res.into_iter()
            .map(|r| BulkAssetIdStatusDto {
                id: r.id,
                success: r.success,
                error: r.error,
            })
            .collect(),
    ))
}

#[utoipa::path(
    delete,
    path = "/albums/{id}/assets",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Remove assets from album", body = [BulkAssetIdStatusDto]))
)]
pub async fn remove_assets_from_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<BulkAssetIdStatusDto>>> {
    require_permission(&principal, Permission::AlbumAssetDelete)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let res = svc.remove_assets(&principal, id, &body.ids).await?;
    Ok(Json(
        res.into_iter()
            .map(|r| BulkAssetIdStatusDto {
                id: r.id,
                success: r.success,
                error: r.error,
            })
            .collect(),
    ))
}

#[utoipa::path(
    put,
    path = "/albums/{id}/users",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    request_body = AddAlbumUsersBody,
    responses((status = 200, description = "Add users to album", body = AlbumDetailResponse))
)]
pub async fn add_users_to_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
    Json(body): Json<AddAlbumUsersBody>,
) -> HttpResult<Json<AlbumDetailResponse>> {
    require_permission(&principal, Permission::AlbumUserCreate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let items: Vec<AddAlbumUserItem> = body
        .album_users
        .into_iter()
        .map(|u| AddAlbumUserItem {
            user_id: u.user_id,
            role: u.role,
        })
        .collect();
    let detail = svc.add_users(&principal, id, &items).await?;
    Ok(Json(detail.into()))
}

#[utoipa::path(
    put,
    path = "/albums/{id}/user/{userId}",
    tag = "Albums",
    params(
        ("id" = AlbumId, Path, description = "Album ID"),
        ("userId" = UserId, Path, description = "User ID")
    ),
    request_body = UpdateAlbumUserBody,
    responses((status = 204, description = "Update album user role"))
)]
pub async fn update_album_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, user_id)): Path<(AlbumId, UserId)>,
    Json(body): Json<UpdateAlbumUserBody>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::AlbumUserUpdate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    svc.update_user_role(&principal, id, user_id, body.role)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/albums/{id}/user/{userId}",
    tag = "Albums",
    params(
        ("id" = AlbumId, Path, description = "Album ID"),
        ("userId" = String, Path, description = "User ID or 'me'")
    ),
    responses((status = 204, description = "Remove user from album"))
)]
pub async fn remove_user_from_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, raw_user_id)): Path<(AlbumId, String)>,
) -> HttpResult<StatusCode> {
    let user_id = parse_user_id_or_me(&raw_user_id, principal.user_id)?;
    if principal.user_id != user_id {
        require_permission(&principal, Permission::AlbumUserDelete)?;
    }
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    svc.remove_user(&principal, id, user_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/albums/{id}/map-markers",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    responses((status = 200, description = "Get album map markers", body = [AlbumMapMarkerDto]))
)]
pub async fn get_album_map_markers(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AlbumId>,
) -> HttpResult<Json<Vec<AlbumMapMarkerDto>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::AlbumRead)?;
    }
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::Album,
            Permission::AlbumRead,
            id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::NotFound("album not found or no access".into()).into());
    }
    if !principal.show_exif() {
        return Ok(Json(Vec::new()));
    }
    if !principal.is_shared_link() {
        let is_owner: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM albums WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL)",
        )
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_one(state.db.pool())
        .await?;
        if !is_owner {
            let can_see_exif: bool = sqlx::query_scalar(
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
            .bind(id.into_inner())
            .bind(principal.user_id.into_inner())
            .bind(state.now())
            .fetch_one(state.db.pool())
            .await?;
            if !can_see_exif {
                return Ok(Json(Vec::new()));
            }
        }
    }

    let rows = sqlx::query(
        "SELECT a.id, e.latitude, e.longitude, e.city, e.state, e.country
           FROM album_assets aa
           JOIN assets a ON a.id = aa.asset_id
           JOIN asset_exif e ON e.asset_id = a.id
          WHERE aa.album_id = $1
            AND a.status NOT IN ('partial','deleted')
            AND a.visibility <> 'locked'
            AND e.latitude IS NOT NULL
            AND e.longitude IS NOT NULL
          ORDER BY a.file_created_at DESC, a.id DESC",
    )
    .bind(id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(
        rows.into_iter()
            .map(|r| AlbumMapMarkerDto {
                id: AssetId::from_uuid(r.get("id")),
                lat: r.get("latitude"),
                lon: r.get("longitude"),
                city: r.get("city"),
                state: r.get("state"),
                country: r.get("country"),
            })
            .collect(),
    ))
}

#[utoipa::path(
    put,
    path = "/albums/{id}/groups",
    tag = "Albums",
    params(("id" = AlbumId, Path, description = "Album ID")),
    request_body = AddAlbumGroupsBody,
    responses((status = 200, description = "Add user groups to album (v2027)", body = AlbumDetailResponse))
)]
pub async fn add_groups_to_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AlbumId>,
    Json(body): Json<AddAlbumGroupsBody>,
) -> HttpResult<Json<AlbumDetailResponse>> {
    require_permission(&principal, Permission::AlbumUserCreate)?;
    let svc = AlbumService::with_clock(state.db.clone(), state.clock.clone());
    let items: Vec<AddAlbumGroupItem> = body
        .groups
        .into_iter()
        .map(|g| AddAlbumGroupItem {
            group_id: g.group_id,
            role: g.role,
        })
        .collect();
    let detail = svc.add_user_groups(&principal, id, &items).await?;
    Ok(Json(detail.into()))
}

#[utoipa::path(
    delete,
    path = "/albums/{id}/groups/{groupId}",
    tag = "Albums",
    params(
        ("id" = AlbumId, Path, description = "Album ID"),
        ("groupId" = UserGroupId, Path, description = "User Group ID")
    ),
    responses((status = 204, description = "Remove user group from album (v2027)"))
)]
pub async fn remove_group_from_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, group_id)): Path<(AlbumId, UserGroupId)>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::AlbumUserDelete)?;
    let grant_id: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM resource_grants WHERE album_id = $1 AND grantee_group_id = $2",
    )
    .bind(id.into_inner())
    .bind(group_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?;

    let Some(gid) = grant_id else {
        return Err(ApiError::NotFound("album group grant not found".into()).into());
    };

    let grant_svc = GrantService::with_clock(state.db.clone(), state.clock.clone());
    grant_svc
        .revoke_grant(&principal, GrantId::from_uuid(gid))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}
