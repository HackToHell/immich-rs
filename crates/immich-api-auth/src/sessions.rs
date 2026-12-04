use crate::dtos::{SessionCreateDto, SessionCreateResponseDto, SessionResponseDto, SessionUpdateDto};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use chrono::Duration;
use immich_api_core::{generate_token, require_permission, sha256_bytes, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, Permission, SessionId};
use sqlx::Row;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_sessions, create_session, delete_all_sessions))
        .routes(routes!(update_session, delete_session))
        .routes(routes!(lock_session))
}

pub(crate) fn session_dto_from_row(
    row: &sqlx::postgres::PgRow,
    current_session_id: Option<SessionId>,
) -> SessionResponseDto {
    let sid = SessionId::from_uuid(row.get("id"));
    SessionResponseDto {
        id: sid,
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
        current: current_session_id == Some(sid),
        device_type: row.get("device_type"),
        device_os: row.get("device_os"),
        app_version: row.get("app_version"),
        expires_at: row.get("expires_at"),
        is_pending_sync_reset: row.get("is_pending_sync_reset"),
    }
}

#[utoipa::path(
    get,
    path = "/sessions",
    tag = "Sessions",
    operation_id = "getSessions",
    responses(
        (status = 200, description = "Active user sessions", body = [SessionResponseDto])
    )
)]
pub async fn get_sessions(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<SessionResponseDto>>> {
    require_permission(&principal, Permission::SessionRead)?;
    let now = state.now();
    let current_sid = principal.session.as_ref().map(|s| s.id);

    let rows = sqlx::query(
        "SELECT id, created_at, updated_at, device_type, device_os, app_version, expires_at, is_pending_sync_reset
           FROM sessions
          WHERE user_id = $1
            AND (expires_at IS NULL OR expires_at > $2)
          ORDER BY updated_at DESC",
    )
    .bind(principal.user_id.into_inner())
    .bind(now)
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(
        rows.iter()
            .map(|r| session_dto_from_row(r, current_sid))
            .collect(),
    ))
}

#[utoipa::path(
    post,
    path = "/sessions",
    tag = "Sessions",
    operation_id = "createSession",
    request_body = SessionCreateDto,
    responses(
        (status = 201, description = "Session created", body = SessionCreateResponseDto)
    )
)]
pub async fn create_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<SessionCreateDto>,
) -> HttpResult<(StatusCode, Json<SessionCreateResponseDto>)> {
    require_permission(&principal, Permission::SessionCreate)?;
    if principal.session.is_none() {
        return Err(ApiError::Forbidden(
            "interactive session required to mint child sessions".into(),
        )
        .into());
    }

    let raw_token = generate_token();
    let token_hash = sha256_bytes(raw_token.as_bytes());
    let sid = Uuid::now_v7();
    let parent_id = principal.session.as_ref().map(|s| s.id.into_inner());
    let expires_at = req
        .duration
        .map(|secs| state.now() + Duration::seconds(secs.max(1)));
    let device_type = req.device_type.unwrap_or_default();
    let device_os = req.device_os.unwrap_or_default();

    let row = sqlx::query(
        "INSERT INTO sessions (id, user_id, parent_id, token_hash, device_type, device_os, expires_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7)
         RETURNING id, created_at, updated_at, device_type, device_os, app_version, expires_at, is_pending_sync_reset",
    )
    .bind(sid)
    .bind(principal.user_id.into_inner())
    .bind(parent_id)
    .bind(&token_hash)
    .bind(device_type)
    .bind(device_os)
    .bind(expires_at)
    .fetch_one(state.db.pool())
    .await?;

    let session = session_dto_from_row(&row, None);
    Ok((
        StatusCode::CREATED,
        Json(SessionCreateResponseDto {
            session,
            token: raw_token,
        }),
    ))
}

#[utoipa::path(
    put,
    path = "/sessions/{id}",
    tag = "Sessions",
    operation_id = "updateSession",
    params(
        ("id" = Uuid, Path, description = "Session ID")
    ),
    request_body = SessionUpdateDto,
    responses(
        (status = 200, description = "Session updated", body = SessionResponseDto),
        (status = 404, description = "Session not found")
    )
)]
pub async fn update_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SessionId>,
    Json(req): Json<SessionUpdateDto>,
) -> HttpResult<Json<SessionResponseDto>> {
    require_permission(&principal, Permission::SessionUpdate)?;
    let current_sid = principal.session.as_ref().map(|s| s.id);

    let row = sqlx::query(
        "UPDATE sessions
            SET is_pending_sync_reset = COALESCE($3, is_pending_sync_reset)
          WHERE id = $1 AND user_id = $2
         RETURNING id, created_at, updated_at, device_type, device_os, app_version, expires_at, is_pending_sync_reset",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .bind(req.is_pending_sync_reset)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("session not found".into()))?;

    Ok(Json(session_dto_from_row(&row, current_sid)))
}

#[utoipa::path(
    delete,
    path = "/sessions",
    tag = "Sessions",
    operation_id = "deleteAllSessions",
    responses(
        (status = 204, description = "All non-current sessions deleted")
    )
)]
pub async fn delete_all_sessions(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SessionDelete)?;

    if let Some(current) = principal.session {
        sqlx::query("DELETE FROM sessions WHERE user_id = $1 AND id <> $2")
            .bind(principal.user_id.into_inner())
            .bind(current.id.into_inner())
            .execute(state.db.pool())
            .await?;
    } else {
        sqlx::query("DELETE FROM sessions WHERE user_id = $1")
            .bind(principal.user_id.into_inner())
            .execute(state.db.pool())
            .await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/sessions/{id}",
    tag = "Sessions",
    operation_id = "deleteSession",
    params(
        ("id" = Uuid, Path, description = "Session ID")
    ),
    responses(
        (status = 204, description = "Session deleted"),
        (status = 404, description = "Session not found")
    )
)]
pub async fn delete_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SessionId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SessionDelete)?;

    let res = sqlx::query("DELETE FROM sessions WHERE id = $1 AND user_id = $2")
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound("session not found".into()).into());
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/sessions/{id}/lock",
    tag = "Sessions",
    operation_id = "lockSession",
    params(
        ("id" = Uuid, Path, description = "Session ID")
    ),
    responses(
        (status = 204, description = "Session PIN lock enabled"),
        (status = 404, description = "Session not found")
    )
)]
pub async fn lock_session(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SessionId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SessionLock)?;

    let res = sqlx::query(
        "UPDATE sessions SET pin_expires_at = NULL WHERE id = $1 AND user_id = $2",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .execute(state.db.pool())
    .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound("session not found".into()).into());
    }

    Ok(StatusCode::NO_CONTENT)
}
