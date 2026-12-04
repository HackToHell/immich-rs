use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use chrono::{DateTime, Utc};
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{
    ActivityId, AlbumId, ApiError, AssetId, MemoryId, Permission, SmartAlbumId, UserResponseDto,
};
use immich_sharing::{
    ActivityKind, ActivityLevel, ActivityResponseDto, ActivityService, ActivityStatisticsDto,
    ActivityTarget, CreateActivityRequest,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ActivityKindSchema {
    Comment,
    Like,
}

impl From<ActivityKindSchema> for ActivityKind {
    fn from(k: ActivityKindSchema) -> Self {
        match k {
            ActivityKindSchema::Comment => Self::Comment,
            ActivityKindSchema::Like => Self::Like,
        }
    }
}

impl From<ActivityKind> for ActivityKindSchema {
    fn from(k: ActivityKind) -> Self {
        match k {
            ActivityKind::Comment => Self::Comment,
            ActivityKind::Like => Self::Like,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum ActivityLevelSchema {
    Album,
    Asset,
}

impl From<ActivityLevelSchema> for ActivityLevel {
    fn from(l: ActivityLevelSchema) -> Self {
        match l {
            ActivityLevelSchema::Album => Self::Album,
            ActivityLevelSchema::Asset => Self::Asset,
        }
    }
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ListActivitiesQuery {
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
    pub level: Option<ActivityLevelSchema>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct ActivityStatisticsQuery {
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateActivityBody {
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
    #[serde(rename = "type")]
    pub kind: ActivityKindSchema,
    pub comment: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ActivityResponse {
    pub id: ActivityId,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub asset_id: Option<AssetId>,
    pub comment: Option<String>,
    #[serde(rename = "type")]
    pub kind: ActivityKindSchema,
    pub user: UserResponseDto,
    pub created_at: DateTime<Utc>,
}

impl From<ActivityResponseDto> for ActivityResponse {
    fn from(d: ActivityResponseDto) -> Self {
        Self {
            id: d.id,
            album_id: d.album_id,
            smart_album_id: d.smart_album_id,
            memory_id: d.memory_id,
            asset_id: d.asset_id,
            comment: d.comment,
            kind: d.kind.into(),
            user: d.user,
            created_at: d.created_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ActivityStatisticsResponse {
    pub comments: i64,
    pub likes: i64,
}

impl From<ActivityStatisticsDto> for ActivityStatisticsResponse {
    fn from(s: ActivityStatisticsDto) -> Self {
        Self {
            comments: s.comments,
            likes: s.likes,
        }
    }
}

fn resolve_target(
    album_id: Option<AlbumId>,
    smart_album_id: Option<SmartAlbumId>,
    memory_id: Option<MemoryId>,
) -> Result<ActivityTarget, ApiError> {
    match (album_id, smart_album_id, memory_id) {
        (Some(a), None, None) => Ok(ActivityTarget::Album(a)),
        (None, Some(sa), None) => Ok(ActivityTarget::SmartAlbum(sa)),
        (None, None, Some(m)) => Ok(ActivityTarget::Memory(m)),
        _ => Err(ApiError::BadRequest(
            "exactly one of albumId, smartAlbumId, or memoryId must be provided".into(),
        )),
    }
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_activities, create_activity))
        .routes(routes!(get_activity_statistics))
        .routes(routes!(delete_activity))
}

#[utoipa::path(
    get,
    path = "/activities",
    tag = "Activities",
    params(ListActivitiesQuery),
    responses((status = 200, description = "List activities", body = [ActivityResponse]))
)]
pub async fn list_activities(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<ListActivitiesQuery>,
) -> HttpResult<Json<Vec<ActivityResponse>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::ActivityRead)?;
    }
    let target = resolve_target(query.album_id, query.smart_album_id, query.memory_id)?;
    let svc = ActivityService::with_clock(state.db.clone(), state.clock.clone());
    let list = svc
        .list_activities(&principal, target, query.asset_id, query.level.map(Into::into))
        .await?;
    Ok(Json(list.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/activities",
    tag = "Activities",
    request_body = CreateActivityBody,
    responses((status = 201, description = "Create activity", body = ActivityResponse))
)]
pub async fn create_activity(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateActivityBody>,
) -> HttpResult<(StatusCode, Json<ActivityResponse>)> {
    require_permission(&principal, Permission::ActivityCreate)?;
    let svc = ActivityService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateActivityRequest {
        album_id: body.album_id,
        smart_album_id: body.smart_album_id,
        memory_id: body.memory_id,
        asset_id: body.asset_id,
        kind: body.kind.into(),
        comment: body.comment,
    };
    let created = svc.create_activity(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    get,
    path = "/activities/statistics",
    tag = "Activities",
    params(ActivityStatisticsQuery),
    responses((status = 200, description = "Get activity statistics", body = ActivityStatisticsResponse))
)]
pub async fn get_activity_statistics(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<ActivityStatisticsQuery>,
) -> HttpResult<Json<ActivityStatisticsResponse>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::ActivityStatistics)?;
    }
    let target = resolve_target(query.album_id, query.smart_album_id, query.memory_id)?;
    let svc = ActivityService::with_clock(state.db.clone(), state.clock.clone());
    let stats = svc
        .get_statistics(&principal, target, query.asset_id)
        .await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    delete,
    path = "/activities/{id}",
    tag = "Activities",
    params(("id" = ActivityId, Path, description = "Activity ID")),
    responses((status = 204, description = "Delete activity"))
)]
pub async fn delete_activity(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ActivityId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::ActivityDelete)?;
    let svc = ActivityService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete_activity(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
