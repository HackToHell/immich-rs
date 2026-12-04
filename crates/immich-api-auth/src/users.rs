use crate::dtos::{
    avatar_color_str, user_dto_from_row, CalendarHeatmapItemDto, CalendarHeatmapQuery,
    CreateProfileImageResponseDto, UserUpdateMeDto, USER_SELECT_COLS,
};
use axum::body::Body;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{header, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use chrono::NaiveDate;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, ApiResult, Permission, StorageKey, UserId, UserResponseDto};
use sqlx::{Postgres, QueryBuilder, Row};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(search_users))
        .routes(routes!(get_my_user, update_my_user))
        .routes(routes!(get_user))
        .routes(routes!(create_profile_image, delete_profile_image))
        .routes(routes!(get_profile_image))
        .routes(routes!(get_my_preferences, update_my_preferences))
        .routes(routes!(
            get_user_onboarding,
            set_user_onboarding,
            delete_user_onboarding
        ))
        .routes(routes!(
            get_user_license,
            set_user_license,
            delete_user_license
        ))
        .routes(routes!(get_my_calendar_heatmap))
}

pub(crate) async fn query_calendar_heatmap(
    state: &AppState,
    user_id: Uuid,
    q: CalendarHeatmapQuery,
) -> ApiResult<Vec<CalendarHeatmapItemDto>> {
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT (local_date_time AT TIME ZONE 'UTC')::date AS dt, COUNT(*)::bigint AS cnt
           FROM assets
          WHERE owner_id = ",
    );
    qb.push_bind(user_id);
    qb.push(" AND status = 'active' AND deleted_at IS NULL AND visibility <> 'locked'");
    if let Some(start) = q.start_date {
        qb.push(" AND (local_date_time AT TIME ZONE 'UTC')::date >= ");
        qb.push_bind(start);
    }
    if let Some(end) = q.end_date {
        qb.push(" AND (local_date_time AT TIME ZONE 'UTC')::date <= ");
        qb.push_bind(end);
    }
    qb.push(" GROUP BY dt ORDER BY dt ASC");

    let rows = qb.build().fetch_all(state.db.pool()).await?;
    Ok(rows
        .into_iter()
        .map(|r| CalendarHeatmapItemDto {
            date: r.get::<NaiveDate, _>("dt"),
            count: r.get("cnt"),
        })
        .collect())
}

pub(crate) async fn get_user_metadata_json(
    state: &AppState,
    user_id: Uuid,
    key: &str,
) -> ApiResult<Option<serde_json::Value>> {
    let val: Option<serde_json::Value> = sqlx::query_scalar(
        "SELECT value FROM user_metadata WHERE user_id = $1 AND key = $2",
    )
    .bind(user_id)
    .bind(key)
    .fetch_optional(state.db.pool())
    .await?;
    Ok(val)
}

pub(crate) async fn upsert_user_metadata_json(
    state: &AppState,
    user_id: Uuid,
    key: &str,
    value: serde_json::Value,
    merge: bool,
) -> ApiResult<serde_json::Value> {
    if !value.is_object() {
        return Err(ApiError::BadRequest("metadata payload must be a JSON object".into()));
    }
    let sql = if merge {
        "INSERT INTO user_metadata (user_id, key, value)
         VALUES ($1, $2, $3)
         ON CONFLICT (user_id, key) DO UPDATE SET value = user_metadata.value || EXCLUDED.value
         RETURNING value"
    } else {
        "INSERT INTO user_metadata (user_id, key, value)
         VALUES ($1, $2, $3)
         ON CONFLICT (user_id, key) DO UPDATE SET value = EXCLUDED.value
         RETURNING value"
    };
    let updated: serde_json::Value = sqlx::query_scalar(sql)
        .bind(user_id)
        .bind(key)
        .bind(value)
        .fetch_one(state.db.pool())
        .await?;
    Ok(updated)
}

#[utoipa::path(
    get,
    path = "/users",
    tag = "Users",
    operation_id = "searchUsers",
    responses(
        (status = 200, description = "List visible active users", body = [UserResponseDto])
    )
)]
pub async fn search_users(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<UserResponseDto>>> {
    require_permission(&principal, Permission::UserRead)?;
    let sys = state.config.system().await;

    let rows = if sys.server.public_users || principal.is_admin {
        let sql = format!(
            "SELECT {USER_SELECT_COLS} FROM users WHERE status = 'active' AND deleted_at IS NULL ORDER BY created_at ASC"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .fetch_all(state.db.pool())
            .await?
    } else {
        let sql = format!(
            "SELECT {USER_SELECT_COLS} FROM users WHERE (id = $1 OR cluster_group_id = $2) AND status = 'active' AND deleted_at IS NULL ORDER BY created_at ASC"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(principal.user_id.into_inner())
            .bind(principal.cluster_group_id.into_inner())
            .fetch_all(state.db.pool())
            .await?
    };

    Ok(Json(rows.iter().map(user_dto_from_row).collect()))
}

#[utoipa::path(
    get,
    path = "/users/me",
    tag = "Users",
    operation_id = "getMyUser",
    responses(
        (status = 200, description = "Current authenticated user", body = UserResponseDto)
    )
)]
pub async fn get_my_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<UserResponseDto>> {
    require_permission(&principal, Permission::UserRead)?;

    let sql = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE id = $1 AND deleted_at IS NULL"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(principal.user_id.into_inner())
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    put,
    path = "/users/me",
    tag = "Users",
    operation_id = "updateMyUser",
    request_body = UserUpdateMeDto,
    responses(
        (status = 200, description = "Updated current user", body = UserResponseDto)
    )
)]
pub async fn update_my_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<UserUpdateMeDto>,
) -> HttpResult<Json<UserResponseDto>> {
    require_permission(&principal, Permission::UserUpdate)?;

    let sql_cur = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE id = $1 AND deleted_at IS NULL"
    );
    let existing = sqlx::query(sqlx::AssertSqlSafe(sql_cur))
        .bind(principal.user_id.into_inner())
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    let email: String = match req.email {
        Some(e) => {
            let trimmed = e.trim().to_lowercase();
            if trimmed.is_empty() || !trimmed.contains('@') {
                return Err(ApiError::BadRequest("invalid email address".into()).into());
            }
            trimmed
        }
        None => existing.get("email"),
    };
    let name: String = req.name.unwrap_or_else(|| existing.get("name"));
    let avatar_color: Option<String> = match req.avatar_color {
        Some(opt) => opt.map(|c| avatar_color_str(c).to_string()),
        None => existing.get("avatar_color"),
    };

    let sql_upd = format!(
        "UPDATE users
            SET email = $2, name = $3, avatar_color = $4
          WHERE id = $1 AND deleted_at IS NULL
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql_upd))
        .bind(principal.user_id.into_inner())
        .bind(email)
        .bind(name)
        .bind(avatar_color)
        .fetch_one(state.db.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict("email already in use".into());
            }
            ApiError::Database(e)
        })?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    get,
    path = "/users/{id}",
    tag = "Users",
    operation_id = "getUser",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "User details", body = UserResponseDto),
        (status = 404, description = "User not found")
    )
)]
pub async fn get_user(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<UserResponseDto>> {
    require_permission(&principal, Permission::UserRead)?;

    let sql = format!(
        "SELECT {USER_SELECT_COLS} FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id.into_inner())
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    post,
    path = "/users/profile-image",
    tag = "Users",
    operation_id = "createProfileImage",
    responses(
        (status = 201, description = "Profile image uploaded", body = CreateProfileImageResponseDto),
        (status = 400, description = "Missing file")
    )
)]
pub async fn create_profile_image(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    mut multipart: Multipart,
) -> HttpResult<(StatusCode, Json<CreateProfileImageResponseDto>)> {
    require_permission(&principal, Permission::UserProfileImageCreate)?;

    let mut file_bytes: Option<axum::body::Bytes> = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| ApiError::BadRequest(format!("invalid multipart form: {e}")))?
    {
        if field.name() == Some("file") || file_bytes.is_none() {
            let data = field
                .bytes()
                .await
                .map_err(|e| ApiError::BadRequest(format!("failed to read upload field: {e}")))?;
            if !data.is_empty() {
                file_bytes = Some(data);
                break;
            }
        }
    }

    let data = file_bytes.ok_or_else(|| ApiError::BadRequest("missing profile image file".into()))?;
    if data.len() > 16 * 1024 * 1024 {
        return Err(ApiError::PayloadTooLarge("profile image exceeds 16 MiB".into()).into());
    }

    let key_str = format!("profile/{}/profile.bin", principal.user_id);
    let key = StorageKey::parse(&key_str)?;
    state.storage.put_bytes(&key, data).await?;

    let now = state.now();
    let row = sqlx::query(
        "UPDATE users
            SET profile_image_path = $2, profile_changed_at = $3
          WHERE id = $1 AND deleted_at IS NULL
         RETURNING profile_image_path, profile_changed_at",
    )
    .bind(principal.user_id.into_inner())
    .bind(&key_str)
    .bind(now)
    .fetch_one(state.db.pool())
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(CreateProfileImageResponseDto {
            user_id: principal.user_id,
            profile_image_path: row.get("profile_image_path"),
            profile_changed_at: row.get("profile_changed_at"),
        }),
    ))
}

#[utoipa::path(
    delete,
    path = "/users/profile-image",
    tag = "Users",
    operation_id = "deleteProfileImage",
    responses(
        (status = 204, description = "Profile image deleted")
    )
)]
pub async fn delete_profile_image(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::UserProfileImageDelete)?;

    let current_path: Option<String> = sqlx::query_scalar(
        "SELECT profile_image_path FROM users WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?;

    if let Some(path) = current_path
        && !path.is_empty()
        && let Ok(key) = StorageKey::parse(&path)
    {
        let _ = state.storage.delete(&key).await;
    }

    sqlx::query(
        "UPDATE users
            SET profile_image_path = '', profile_changed_at = $2
          WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(principal.user_id.into_inner())
    .bind(state.now())
    .execute(state.db.pool())
    .await?;

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/users/{id}/profile-image",
    tag = "Users",
    operation_id = "getProfileImage",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "Profile image bytes"),
        (status = 404, description = "Profile image not found")
    )
)]
pub async fn get_profile_image(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserId>,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::UserProfileImageRead)?;

    let path: Option<String> = sqlx::query_scalar(
        "SELECT profile_image_path FROM users WHERE id = $1 AND status = 'active' AND deleted_at IS NULL",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?;

    let path = path
        .filter(|p| !p.is_empty())
        .ok_or_else(|| ApiError::NotFound("profile image not found".into()))?;

    let key = StorageKey::parse(&path)?;
    let bytes = state.storage.get_bytes(&key).await?;

    Ok((
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/octet-stream")],
        Body::from(bytes),
    )
        .into_response())
}

#[utoipa::path(
    get,
    path = "/users/me/preferences",
    tag = "Users",
    operation_id = "getMyPreferences",
    responses(
        (status = 200, description = "Current user preferences", body = serde_json::Value)
    )
)]
pub async fn get_my_preferences(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserPreferenceRead)?;
    let val = get_user_metadata_json(&state, principal.user_id.into_inner(), "preferences")
        .await?
        .unwrap_or_else(|| serde_json::json!({}));
    Ok(Json(val))
}

#[utoipa::path(
    put,
    path = "/users/me/preferences",
    tag = "Users",
    operation_id = "updateMyPreferences",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Updated user preferences", body = serde_json::Value)
    )
)]
pub async fn update_my_preferences(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<serde_json::Value>,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserPreferenceUpdate)?;
    let updated =
        upsert_user_metadata_json(&state, principal.user_id.into_inner(), "preferences", body, true)
            .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    get,
    path = "/users/me/onboarding",
    tag = "Users",
    operation_id = "getUserOnboarding",
    responses(
        (status = 200, description = "User onboarding state", body = serde_json::Value)
    )
)]
pub async fn get_user_onboarding(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserOnboardingRead)?;
    let val = get_user_metadata_json(&state, principal.user_id.into_inner(), "onboarding")
        .await?
        .unwrap_or_else(|| serde_json::json!({ "isOnboarded": false }));
    Ok(Json(val))
}

#[utoipa::path(
    put,
    path = "/users/me/onboarding",
    tag = "Users",
    operation_id = "setUserOnboarding",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "User onboarding updated", body = serde_json::Value)
    )
)]
pub async fn set_user_onboarding(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<serde_json::Value>,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserOnboardingUpdate)?;
    let updated =
        upsert_user_metadata_json(&state, principal.user_id.into_inner(), "onboarding", body, true)
            .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/users/me/onboarding",
    tag = "Users",
    operation_id = "deleteUserOnboarding",
    responses(
        (status = 204, description = "User onboarding cleared")
    )
)]
pub async fn delete_user_onboarding(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::UserOnboardingDelete)?;
    sqlx::query("DELETE FROM user_metadata WHERE user_id = $1 AND key = 'onboarding'")
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/users/me/license",
    tag = "Users",
    operation_id = "getUserLicense",
    responses(
        (status = 200, description = "User license details", body = serde_json::Value),
        (status = 404, description = "License not found")
    )
)]
pub async fn get_user_license(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserLicenseRead)?;
    let val = get_user_metadata_json(&state, principal.user_id.into_inner(), "license")
        .await?
        .ok_or_else(|| ApiError::NotFound("user license not found".into()))?;
    Ok(Json(val))
}

#[utoipa::path(
    put,
    path = "/users/me/license",
    tag = "Users",
    operation_id = "setUserLicense",
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "User license saved", body = serde_json::Value)
    )
)]
pub async fn set_user_license(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<serde_json::Value>,
) -> HttpResult<Json<serde_json::Value>> {
    require_permission(&principal, Permission::UserLicenseUpdate)?;
    let updated =
        upsert_user_metadata_json(&state, principal.user_id.into_inner(), "license", body, false)
            .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/users/me/license",
    tag = "Users",
    operation_id = "deleteUserLicense",
    responses(
        (status = 204, description = "User license deleted")
    )
)]
pub async fn delete_user_license(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::UserLicenseDelete)?;
    sqlx::query("DELETE FROM user_metadata WHERE user_id = $1 AND key = 'license'")
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/users/me/calendar-heatmap",
    tag = "Users",
    operation_id = "getMyCalendarHeatmap",
    params(
        ("startDate" = Option<NaiveDate>, Query, description = "Inclusive UTC start date"),
        ("endDate" = Option<NaiveDate>, Query, description = "Inclusive UTC end date")
    ),
    responses(
        (status = 200, description = "Daily asset counts", body = [CalendarHeatmapItemDto])
    )
)]
pub async fn get_my_calendar_heatmap(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<CalendarHeatmapQuery>,
) -> HttpResult<Json<Vec<CalendarHeatmapItemDto>>> {
    require_permission(&principal, Permission::UserRead)?;
    let items = query_calendar_heatmap(&state, principal.user_id.into_inner(), query).await?;
    Ok(Json(items))
}
