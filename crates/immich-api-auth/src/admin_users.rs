use crate::dtos::{
    avatar_color_str, user_dto_from_row, CalendarHeatmapItemDto, CalendarHeatmapQuery,
    SessionResponseDto, UserAdminCreateDto, UserAdminDeleteDto, UserAdminUpdateDto,
    UserSearchQuery, UserStatisticsResponseDto, USER_SELECT_COLS,
};
use crate::sessions::session_dto_from_row;
use crate::users::{get_user_metadata_json, query_calendar_heatmap, upsert_user_metadata_json};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{hash_secret, require_admin, require_permission, AdminUser, AppState, HttpResult};
use immich_core::{ApiError, Permission, UserId, UserResponseDto};
use sqlx::Row;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(search_users_admin, create_user_admin))
        .routes(routes!(
            get_user_admin,
            update_user_admin,
            delete_user_admin
        ))
        .routes(routes!(restore_user_admin))
        .routes(routes!(
            get_user_preferences_admin,
            update_user_preferences_admin
        ))
        .routes(routes!(get_user_sessions_admin))
        .routes(routes!(get_user_statistics_admin))
        .routes(routes!(get_user_calendar_heatmap_admin))
}

#[utoipa::path(
    get,
    path = "/admin/users",
    tag = "Users (admin)",
    operation_id = "searchUsersAdmin",
    params(
        ("withDeleted" = Option<bool>, Query, description = "Include soft-deleted users")
    ),
    responses(
        (status = 200, description = "All users", body = [UserResponseDto])
    )
)]
pub async fn search_users_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Query(query): Query<UserSearchQuery>,
) -> HttpResult<Json<Vec<UserResponseDto>>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserRead)?;

    let sql = if query.with_deleted.unwrap_or(false) {
        format!("SELECT {USER_SELECT_COLS} FROM users ORDER BY created_at ASC")
    } else {
        format!("SELECT {USER_SELECT_COLS} FROM users WHERE deleted_at IS NULL ORDER BY created_at ASC")
    };
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .fetch_all(state.db.pool())
        .await?;

    Ok(Json(rows.iter().map(user_dto_from_row).collect()))
}

#[utoipa::path(
    post,
    path = "/admin/users",
    tag = "Users (admin)",
    operation_id = "createUserAdmin",
    request_body = UserAdminCreateDto,
    responses(
        (status = 201, description = "User created", body = UserResponseDto),
        (status = 409, description = "Email already exists")
    )
)]
pub async fn create_user_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(req): Json<UserAdminCreateDto>,
) -> HttpResult<(StatusCode, Json<UserResponseDto>)> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserCreate)?;

    let email = req.email.trim().to_lowercase();
    if email.is_empty() || !email.contains('@') {
        return Err(ApiError::BadRequest("invalid email address".into()).into());
    }
    if req.password.is_empty() {
        return Err(ApiError::BadRequest("password cannot be empty".into()).into());
    }

    let pw_hash = hash_secret(&req.password).map_err(ApiError::Internal)?;
    let mut tx = state.db.begin().await?;

    let cg_id = if let Some(cg) = req.cluster_group_id {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM cluster_groups WHERE id = $1)",
        )
        .bind(cg.into_inner())
        .fetch_one(tx.as_conn())
        .await?;
        if !exists {
            return Err(ApiError::NotFound("cluster group not found".into()).into());
        }
        cg.into_inner()
    } else {
        let new_cg = Uuid::now_v7();
        sqlx::query("INSERT INTO cluster_groups (id) VALUES ($1)")
            .bind(new_cg)
            .execute(tx.as_conn())
            .await?;
        new_cg
    };

    let uid = Uuid::now_v7();
    let color_str = req.avatar_color.map(avatar_color_str);
    let sql = format!(
        "INSERT INTO users (
            id, email, password_hash, name, is_admin, should_change_password,
            avatar_color, storage_label, quota_size_in_bytes, status, cluster_group_id
         ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active', $10)
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(uid)
        .bind(&email)
        .bind(&pw_hash)
        .bind(req.name.trim())
        .bind(req.is_admin.unwrap_or(false))
        .bind(req.should_change_password.unwrap_or(true))
        .bind(color_str)
        .bind(req.storage_label)
        .bind(req.quota_size_in_bytes)
        .bind(cg_id)
        .fetch_one(tx.as_conn())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict("email or storageLabel already exists".into());
            }
            ApiError::Database(e)
        })?;

    tx.commit().await?;
    Ok((StatusCode::CREATED, Json(user_dto_from_row(&row))))
}

#[utoipa::path(
    get,
    path = "/admin/users/{id}",
    tag = "Users (admin)",
    operation_id = "getUserAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "User details", body = UserResponseDto),
        (status = 404, description = "User not found")
    )
)]
pub async fn get_user_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<UserResponseDto>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserRead)?;

    let sql = format!("SELECT {USER_SELECT_COLS} FROM users WHERE id = $1");
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id.into_inner())
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    put,
    path = "/admin/users/{id}",
    tag = "Users (admin)",
    operation_id = "updateUserAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    request_body = UserAdminUpdateDto,
    responses(
        (status = 200, description = "User updated", body = UserResponseDto),
        (status = 404, description = "User not found")
    )
)]
pub async fn update_user_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
    Json(req): Json<UserAdminUpdateDto>,
) -> HttpResult<Json<UserResponseDto>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserUpdate)?;

    let sql_cur = format!("SELECT {USER_SELECT_COLS}, password_hash FROM users WHERE id = $1");
    let existing = sqlx::query(sqlx::AssertSqlSafe(sql_cur))
        .bind(id.into_inner())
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
    let password_hash: Option<String> = match req.password {
        Some(pw) if !pw.is_empty() => Some(hash_secret(&pw).map_err(ApiError::Internal)?),
        Some(_) => return Err(ApiError::BadRequest("password cannot be empty".into()).into()),
        None => existing.get("password_hash"),
    };
    let name: String = req.name.unwrap_or_else(|| existing.get("name"));
    let should_change_password: bool = req
        .should_change_password
        .unwrap_or_else(|| existing.get("should_change_password"));
    let avatar_color: Option<String> = match req.avatar_color {
        Some(opt) => opt.map(|c| avatar_color_str(c).to_string()),
        None => existing.get("avatar_color"),
    };
    let storage_label: Option<String> = match req.storage_label {
        Some(opt) => opt,
        None => existing.get("storage_label"),
    };
    let quota_size_in_bytes: Option<i64> = match req.quota_size_in_bytes {
        Some(opt) => opt,
        None => existing.get("quota_size_in_bytes"),
    };
    let is_admin: bool = req.is_admin.unwrap_or_else(|| existing.get("is_admin"));

    let sql_upd = format!(
        "UPDATE users
            SET email = $2,
                password_hash = $3,
                name = $4,
                should_change_password = $5,
                avatar_color = $6,
                storage_label = $7,
                quota_size_in_bytes = $8,
                is_admin = $9
          WHERE id = $1
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql_upd))
        .bind(id.into_inner())
        .bind(email)
        .bind(password_hash)
        .bind(name)
        .bind(should_change_password)
        .bind(avatar_color)
        .bind(storage_label)
        .bind(quota_size_in_bytes)
        .bind(is_admin)
        .fetch_one(state.db.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict("email or storageLabel already exists".into());
            }
            ApiError::Database(e)
        })?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    delete,
    path = "/admin/users/{id}",
    tag = "Users (admin)",
    operation_id = "deleteUserAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    request_body = Option<UserAdminDeleteDto>,
    responses(
        (status = 200, description = "User deleted or marked for deletion", body = UserResponseDto),
        (status = 400, description = "Cannot delete own admin account"),
        (status = 404, description = "User not found")
    )
)]
pub async fn delete_user_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
    body: Option<Json<UserAdminDeleteDto>>,
) -> HttpResult<Json<UserResponseDto>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserDelete)?;

    if id == principal.user_id {
        return Err(ApiError::BadRequest("cannot delete your own admin account".into()).into());
    }

    let force = body.and_then(|Json(b)| b.force).unwrap_or(false);
    let row = if force {
        let sql = format!("DELETE FROM users WHERE id = $1 RETURNING {USER_SELECT_COLS}");
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.into_inner())
            .fetch_optional(state.db.pool())
            .await?
            .ok_or_else(|| ApiError::NotFound("user not found".into()))?
    } else {
        let sql = format!(
            "UPDATE users
                SET deleted_at = $2, status = 'removing'
              WHERE id = $1 AND deleted_at IS NULL
             RETURNING {USER_SELECT_COLS}"
        );
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.into_inner())
            .bind(state.now())
            .fetch_optional(state.db.pool())
            .await?
            .ok_or_else(|| ApiError::NotFound("user not found".into()))?
    };

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    post,
    path = "/admin/users/{id}/restore",
    tag = "Users (admin)",
    operation_id = "restoreUserAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "Soft-deleted user restored", body = UserResponseDto),
        (status = 404, description = "Deleted user not found")
    )
)]
pub async fn restore_user_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<UserResponseDto>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserUpdate)?;

    let sql = format!(
        "UPDATE users
            SET deleted_at = NULL, status = 'active'
          WHERE id = $1 AND deleted_at IS NOT NULL
         RETURNING {USER_SELECT_COLS}"
    );
    let row = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(id.into_inner())
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("deleted user not found".into()))?;

    Ok(Json(user_dto_from_row(&row)))
}

#[utoipa::path(
    get,
    path = "/admin/users/{id}/preferences",
    tag = "Users (admin)",
    operation_id = "getUserPreferencesAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "User preferences", body = serde_json::Value)
    )
)]
pub async fn get_user_preferences_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<serde_json::Value>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserRead)?;
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
        .bind(id.into_inner())
        .fetch_one(state.db.pool())
        .await?;
    if !exists {
        return Err(ApiError::NotFound("user not found".into()).into());
    }
    let val = get_user_metadata_json(&state, id.into_inner(), "preferences")
        .await?
        .unwrap_or_else(|| serde_json::json!({}));
    Ok(Json(val))
}

#[utoipa::path(
    put,
    path = "/admin/users/{id}/preferences",
    tag = "Users (admin)",
    operation_id = "updateUserPreferencesAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    request_body = serde_json::Value,
    responses(
        (status = 200, description = "Updated user preferences", body = serde_json::Value)
    )
)]
pub async fn update_user_preferences_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
    Json(body): Json<serde_json::Value>,
) -> HttpResult<Json<serde_json::Value>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserUpdate)?;
    let exists: bool = sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
        .bind(id.into_inner())
        .fetch_one(state.db.pool())
        .await?;
    if !exists {
        return Err(ApiError::NotFound("user not found".into()).into());
    }
    let updated =
        upsert_user_metadata_json(&state, id.into_inner(), "preferences", body, true).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    get,
    path = "/admin/users/{id}/sessions",
    tag = "Users (admin)",
    operation_id = "getUserSessionsAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "User sessions", body = [SessionResponseDto])
    )
)]
pub async fn get_user_sessions_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<Vec<SessionResponseDto>>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminSessionRead)?;
    let now = state.now();

    let rows = sqlx::query(
        "SELECT id, created_at, updated_at, device_type, device_os, app_version, expires_at, is_pending_sync_reset
           FROM sessions
          WHERE user_id = $1
            AND (expires_at IS NULL OR expires_at > $2)
          ORDER BY updated_at DESC",
    )
    .bind(id.into_inner())
    .bind(now)
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(
        rows.iter()
            .map(|r| session_dto_from_row(r, None))
            .collect(),
    ))
}

#[utoipa::path(
    get,
    path = "/admin/users/{id}/statistics",
    tag = "Users (admin)",
    operation_id = "getUserStatisticsAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 200, description = "User asset and quota statistics", body = UserStatisticsResponseDto),
        (status = 404, description = "User not found")
    )
)]
pub async fn get_user_statistics_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
) -> HttpResult<Json<UserStatisticsResponseDto>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserRead)?;

    let user_row = sqlx::query(
        "SELECT quota_size_in_bytes, quota_usage_in_bytes FROM users WHERE id = $1",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("user not found".into()))?;

    let stats_row = sqlx::query(
        "SELECT
            COUNT(*) FILTER (WHERE type = 'IMAGE')::bigint AS images,
            COUNT(*) FILTER (WHERE type = 'VIDEO')::bigint AS videos,
            COALESCE(SUM(file_size_in_bytes), 0)::bigint AS total_bytes
           FROM assets
          WHERE owner_id = $1 AND status <> 'deleted' AND deleted_at IS NULL",
    )
    .bind(id.into_inner())
    .fetch_one(state.db.pool())
    .await?;

    Ok(Json(UserStatisticsResponseDto {
        images: stats_row.get("images"),
        videos: stats_row.get("videos"),
        quota_size_in_bytes: user_row.get("quota_size_in_bytes"),
        quota_usage_in_bytes: user_row.get("quota_usage_in_bytes"),
        total_bytes: stats_row.get("total_bytes"),
    }))
}

#[utoipa::path(
    get,
    path = "/admin/users/{id}/calendar-heatmap",
    tag = "Users (admin)",
    operation_id = "getUserCalendarHeatmapAdmin",
    params(
        ("id" = Uuid, Path, description = "User ID"),
        ("startDate" = Option<NaiveDate>, Query, description = "Inclusive UTC start date"),
        ("endDate" = Option<NaiveDate>, Query, description = "Inclusive UTC end date")
    ),
    responses(
        (status = 200, description = "Daily asset counts", body = [CalendarHeatmapItemDto])
    )
)]
pub async fn get_user_calendar_heatmap_admin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<UserId>,
    Query(query): Query<CalendarHeatmapQuery>,
) -> HttpResult<Json<Vec<CalendarHeatmapItemDto>>> {
    require_admin(&principal)?;
    require_permission(&principal, Permission::AdminUserRead)?;
    let items = query_calendar_heatmap(&state, id.into_inner(), query).await?;
    Ok(Json(items))
}
