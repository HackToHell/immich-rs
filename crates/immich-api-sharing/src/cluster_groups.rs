use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use chrono::{DateTime, Utc};
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{
    ApiError, ClusterGroupId, Job, JobId, Permission, UserAvatarColor, UserId, UserResponseDto,
    UserStatus,
};
use immich_sharing::{
    ClusterGroupAndPeopleService, ClusterGroupRequestDto, CreateClusterGroupRequest,
};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClusterGroupRequestResponse {
    pub id: Uuid,
    pub cluster_group_id: ClusterGroupId,
    pub user_id: UserId,
    pub invited_by_id: Option<UserId>,
    pub created_at: DateTime<Utc>,
}

impl From<ClusterGroupRequestDto> for ClusterGroupRequestResponse {
    fn from(d: ClusterGroupRequestDto) -> Self {
        Self {
            id: d.id,
            cluster_group_id: d.cluster_group_id,
            user_id: d.user_id,
            invited_by_id: d.invited_by_id,
            created_at: d.created_at,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateClusterGroupRequestBody {
    #[serde(alias = "userId")]
    pub target_user_id: Option<UserId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ClusterGroupIdResponse {
    pub cluster_group_id: ClusterGroupId,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RegeneratePeopleResponse {
    pub job_id: JobId,
    pub cluster_group_id: ClusterGroupId,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_my_cluster_group_requests))
        .routes(routes!(accept_cluster_group_request))
        .routes(routes!(delete_cluster_group_request))
        .routes(routes!(
            list_cluster_group_requests,
            create_cluster_group_request
        ))
        .routes(routes!(list_cluster_group_users))
        .routes(routes!(leave_cluster_group))
        .routes(routes!(regenerate_cluster_group_people))
}

#[utoipa::path(
    get,
    path = "/cluster-groups/requests",
    tag = "Cluster Groups",
    responses((status = 200, description = "List cluster group requests for caller", body = [ClusterGroupRequestResponse]))
)]
pub async fn list_my_cluster_group_requests(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<ClusterGroupRequestResponse>>> {
    require_permission(&principal, Permission::ClusterGroupRequestRead)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let list = svc.list_requests(&principal).await?;
    Ok(Json(list.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/cluster-groups/requests/{id}/accept",
    tag = "Cluster Groups",
    params(("id" = Uuid, Path, description = "Cluster group request ID")),
    responses((status = 200, description = "Accept cluster group request", body = ClusterGroupIdResponse))
)]
pub async fn accept_cluster_group_request(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<ClusterGroupIdResponse>> {
    require_permission(&principal, Permission::ClusterGroupRequestCreate)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let cluster_group_id = svc.accept_request(&principal, id).await?;
    Ok(Json(ClusterGroupIdResponse { cluster_group_id }))
}

#[utoipa::path(
    delete,
    path = "/cluster-groups/requests/{id}",
    tag = "Cluster Groups",
    params(("id" = Uuid, Path, description = "Cluster group request ID")),
    responses((status = 204, description = "Delete cluster group request"))
)]
pub async fn delete_cluster_group_request(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::ClusterGroupRequestDelete)?;
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete_request(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/cluster-groups/{id}/requests",
    tag = "Cluster Groups",
    params(("id" = ClusterGroupId, Path, description = "Cluster group ID")),
    responses((status = 200, description = "List requests for a cluster group", body = [ClusterGroupRequestResponse]))
)]
pub async fn list_cluster_group_requests(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ClusterGroupId>,
) -> HttpResult<Json<Vec<ClusterGroupRequestResponse>>> {
    require_permission(&principal, Permission::ClusterGroupRequestRead)?;
    if principal.cluster_group_id != id && !principal.is_admin {
        return Err(
            ApiError::Forbidden("cannot list requests for another cluster group".into()).into(),
        );
    }

    let rows = sqlx::query(
        "SELECT id, cluster_group_id, user_id, invited_by_id, created_at
           FROM cluster_group_requests
          WHERE cluster_group_id = $1
          ORDER BY created_at DESC",
    )
    .bind(id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(
        rows.into_iter()
            .map(|r| ClusterGroupRequestResponse {
                id: r.get("id"),
                cluster_group_id: ClusterGroupId::from_uuid(r.get("cluster_group_id")),
                user_id: UserId::from_uuid(r.get("user_id")),
                invited_by_id: r
                    .get::<Option<Uuid>, _>("invited_by_id")
                    .map(UserId::from_uuid),
                created_at: r.get("created_at"),
            })
            .collect(),
    ))
}

#[utoipa::path(
    put,
    path = "/cluster-groups/{id}/requests",
    tag = "Cluster Groups",
    params(("id" = ClusterGroupId, Path, description = "Cluster group ID")),
    request_body = CreateClusterGroupRequestBody,
    responses((status = 201, description = "Invite user or request to join cluster group", body = ClusterGroupRequestResponse))
)]
pub async fn create_cluster_group_request(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ClusterGroupId>,
    body: Bytes,
) -> HttpResult<(StatusCode, Json<ClusterGroupRequestResponse>)> {
    require_permission(&principal, Permission::ClusterGroupRequestCreate)?;
    let parsed: CreateClusterGroupRequestBody = if body.is_empty() {
        CreateClusterGroupRequestBody::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid JSON body: {e}")))?
    };

    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateClusterGroupRequest {
        target_user_id: parsed.target_user_id,
        cluster_group_id: Some(id),
    };
    let created = svc.create_request(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    get,
    path = "/cluster-groups/{id}/users",
    tag = "Cluster Groups",
    params(("id" = ClusterGroupId, Path, description = "Cluster group ID")),
    responses((status = 200, description = "List users in cluster group", body = [UserResponseDto]))
)]
pub async fn list_cluster_group_users(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ClusterGroupId>,
) -> HttpResult<Json<Vec<UserResponseDto>>> {
    require_permission(&principal, Permission::ClusterGroupRead)?;
    if principal.cluster_group_id == id {
        let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
        let users = svc.list_users(&principal).await?;
        return Ok(Json(users));
    }

    if !principal.is_admin {
        return Err(
            ApiError::Forbidden("cannot list users of another cluster group".into()).into(),
        );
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
    .bind(id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(rows.iter().map(user_dto_from_pg_row).collect()))
}

#[utoipa::path(
    post,
    path = "/cluster-groups/{id}/leave",
    tag = "Cluster Groups",
    params(("id" = ClusterGroupId, Path, description = "Cluster group ID")),
    responses((status = 200, description = "Leave cluster group into a fresh isolated group", body = ClusterGroupIdResponse))
)]
pub async fn leave_cluster_group(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ClusterGroupId>,
) -> HttpResult<Json<ClusterGroupIdResponse>> {
    require_permission(&principal, Permission::ClusterGroupLeave)?;
    if principal.cluster_group_id != id {
        return Err(
            ApiError::Forbidden("you are not a member of this cluster group".into()).into(),
        );
    }
    let svc = ClusterGroupAndPeopleService::with_clock(state.db.clone(), state.clock.clone());
    let cluster_group_id = svc.leave_cluster_group(&principal).await?;
    Ok(Json(ClusterGroupIdResponse { cluster_group_id }))
}

#[utoipa::path(
    post,
    path = "/cluster-groups/{id}/regenerate-people",
    tag = "Cluster Groups",
    params(("id" = ClusterGroupId, Path, description = "Cluster group ID")),
    responses((status = 202, description = "Enqueue RecognizeFaces job for cluster group", body = RegeneratePeopleResponse))
)]
pub async fn regenerate_cluster_group_people(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ClusterGroupId>,
) -> HttpResult<(StatusCode, Json<RegeneratePeopleResponse>)> {
    require_permission(&principal, Permission::ClusterGroupRead)?;
    if principal.cluster_group_id != id && !principal.is_admin {
        return Err(ApiError::Forbidden(
            "cannot regenerate people for another cluster group".into(),
        )
        .into());
    }

    let exists: bool =
        sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM cluster_groups WHERE id = $1)")
            .bind(id.into_inner())
            .fetch_one(state.db.pool())
            .await?;
    if !exists {
        return Err(ApiError::NotFound("cluster group not found".into()).into());
    }

    let job = Job::RecognizeFaces {
        cluster_group_id: id,
        deferred: false,
    };
    let job_id = state.jobs.enqueue_now(&job, 0, None).await?;
    Ok((
        StatusCode::ACCEPTED,
        Json(RegeneratePeopleResponse {
            job_id,
            cluster_group_id: id,
        }),
    ))
}

fn user_dto_from_pg_row(row: &sqlx::postgres::PgRow) -> UserResponseDto {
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
