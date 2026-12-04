use crate::dtos::{
    ApiKeyCreateDto, ApiKeyCreateResponseDto, ApiKeyResponseDto, ApiKeyUpdateDto,
};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{generate_token, require_permission, sha256_bytes, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, ApiKeyId, Permission};
use sqlx::Row;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_api_keys, create_api_key))
        .routes(routes!(get_my_api_key))
        .routes(routes!(get_api_key, update_api_key, delete_api_key))
        .routes(routes!(rotate_api_key))
}

fn api_key_dto_from_row(row: &sqlx::postgres::PgRow) -> ApiKeyResponseDto {
    let perms_raw: Vec<String> = row.get("permissions");
    let permissions = perms_raw
        .iter()
        .filter_map(|s| Permission::from_str_opt(s))
        .collect();
    ApiKeyResponseDto {
        id: ApiKeyId::from_uuid(row.get("id")),
        name: row.get("name"),
        permissions,
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

#[utoipa::path(
    get,
    path = "/api-keys",
    tag = "API keys",
    operation_id = "getApiKeys",
    responses(
        (status = 200, description = "List user API keys", body = [ApiKeyResponseDto])
    )
)]
pub async fn get_api_keys(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<ApiKeyResponseDto>>> {
    require_permission(&principal, Permission::ApiKeyRead)?;

    let rows = sqlx::query(
        "SELECT id, name, permissions, created_at, updated_at
           FROM api_keys
          WHERE user_id = $1
          ORDER BY created_at DESC",
    )
    .bind(principal.user_id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    Ok(Json(rows.iter().map(api_key_dto_from_row).collect()))
}

#[utoipa::path(
    get,
    path = "/api-keys/me",
    tag = "API keys",
    operation_id = "getMyApiKey",
    responses(
        (status = 200, description = "Current API key info", body = ApiKeyResponseDto),
        (status = 400, description = "Not authenticated with an API key")
    )
)]
pub async fn get_my_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<ApiKeyResponseDto>> {
    require_permission(&principal, Permission::ApiKeyRead)?;
    let Some(ak) = principal.api_key else {
        return Err(ApiError::BadRequest("not authenticated with an API key".into()).into());
    };

    let row = sqlx::query(
        "SELECT id, name, permissions, created_at, updated_at
           FROM api_keys
          WHERE id = $1 AND user_id = $2",
    )
    .bind(ak.id.into_inner())
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("API key not found".into()))?;

    Ok(Json(api_key_dto_from_row(&row)))
}

#[utoipa::path(
    get,
    path = "/api-keys/{id}",
    tag = "API keys",
    operation_id = "getApiKey",
    params(
        ("id" = Uuid, Path, description = "API Key ID")
    ),
    responses(
        (status = 200, description = "API key details", body = ApiKeyResponseDto),
        (status = 404, description = "API key not found")
    )
)]
pub async fn get_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ApiKeyId>,
) -> HttpResult<Json<ApiKeyResponseDto>> {
    require_permission(&principal, Permission::ApiKeyRead)?;

    let row = sqlx::query(
        "SELECT id, name, permissions, created_at, updated_at
           FROM api_keys
          WHERE id = $1 AND user_id = $2",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("API key not found".into()))?;

    Ok(Json(api_key_dto_from_row(&row)))
}

#[utoipa::path(
    post,
    path = "/api-keys",
    tag = "API keys",
    operation_id = "createApiKey",
    request_body = ApiKeyCreateDto,
    responses(
        (status = 201, description = "API key created", body = ApiKeyCreateResponseDto),
        (status = 400, description = "Invalid permissions")
    )
)]
pub async fn create_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<ApiKeyCreateDto>,
) -> HttpResult<(StatusCode, Json<ApiKeyCreateResponseDto>)> {
    require_permission(&principal, Permission::ApiKeyCreate)?;
    if req.permissions.is_empty() {
        return Err(ApiError::BadRequest("permissions cannot be empty".into()).into());
    }
    // Prevent API key privilege escalation: an API key can only grant a subset of its own permissions
    if let Some(ref caller_key) = principal.api_key {
        let caller_has_all = caller_key.permissions.contains(&Permission::All);
        for p in &req.permissions {
            if (*p == Permission::All && !caller_has_all)
                || (!caller_has_all && !caller_key.permissions.contains(p))
            {
                return Err(ApiError::Forbidden(format!(
                    "cannot grant permission `{}` not held by caller API key",
                    p.as_str()
                ))
                .into());
            }
        }
    }

    let secret = generate_token();
    let key_hash = sha256_bytes(secret.as_bytes());
    let id = Uuid::now_v7();
    let name = req
        .name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("API Key")
        .to_string();
    let perm_strs: Vec<String> = req
        .permissions
        .iter()
        .map(|p| p.as_str().to_string())
        .collect();

    let row = sqlx::query(
        "INSERT INTO api_keys (id, user_id, name, key_hash, permissions)
         VALUES ($1, $2, $3, $4, $5)
         RETURNING id, name, permissions, created_at, updated_at",
    )
    .bind(id)
    .bind(principal.user_id.into_inner())
    .bind(name)
    .bind(&key_hash)
    .bind(&perm_strs)
    .fetch_one(state.db.pool())
    .await?;

    Ok((
        StatusCode::CREATED,
        Json(ApiKeyCreateResponseDto {
            secret,
            api_key: api_key_dto_from_row(&row),
        }),
    ))
}

#[utoipa::path(
    put,
    path = "/api-keys/{id}",
    tag = "API keys",
    operation_id = "updateApiKey",
    params(
        ("id" = Uuid, Path, description = "API Key ID")
    ),
    request_body = ApiKeyUpdateDto,
    responses(
        (status = 200, description = "API key updated", body = ApiKeyResponseDto),
        (status = 404, description = "API key not found")
    )
)]
pub async fn update_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ApiKeyId>,
    Json(req): Json<ApiKeyUpdateDto>,
) -> HttpResult<Json<ApiKeyResponseDto>> {
    require_permission(&principal, Permission::ApiKeyUpdate)?;

    let existing = sqlx::query(
        "SELECT name, permissions FROM api_keys WHERE id = $1 AND user_id = $2",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("API key not found".into()))?;

    let new_name = match req.name {
        Some(n) => {
            let trimmed = n.trim().to_string();
            if trimmed.is_empty() {
                return Err(ApiError::BadRequest("API key name cannot be empty".into()).into());
            }
            trimmed
        }
        None => existing.get("name"),
    };
    let new_perms: Vec<String> = match req.permissions {
        Some(perms) => {
            if perms.is_empty() {
                return Err(ApiError::BadRequest("permissions cannot be empty".into()).into());
            }
            if let Some(ref caller_key) = principal.api_key {
                let caller_has_all = caller_key.permissions.contains(&Permission::All);
                for p in &perms {
                    if (*p == Permission::All && !caller_has_all)
                        || (!caller_has_all && !caller_key.permissions.contains(p))
                    {
                        return Err(ApiError::Forbidden(format!(
                            "cannot grant permission `{}` not held by caller API key",
                            p.as_str()
                        ))
                        .into());
                    }
                }
            }
            perms.iter().map(|p| p.as_str().to_string()).collect()
        }
        None => existing.get("permissions"),
    };

    let row = sqlx::query(
        "UPDATE api_keys
            SET name = $3, permissions = $4
          WHERE id = $1 AND user_id = $2
         RETURNING id, name, permissions, created_at, updated_at",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .bind(new_name)
    .bind(&new_perms)
    .fetch_one(state.db.pool())
    .await?;

    Ok(Json(api_key_dto_from_row(&row)))
}

#[utoipa::path(
    delete,
    path = "/api-keys/{id}",
    tag = "API keys",
    operation_id = "deleteApiKey",
    params(
        ("id" = Uuid, Path, description = "API Key ID")
    ),
    responses(
        (status = 204, description = "API key deleted"),
        (status = 404, description = "API key not found")
    )
)]
pub async fn delete_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ApiKeyId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::ApiKeyDelete)?;

    let res = sqlx::query("DELETE FROM api_keys WHERE id = $1 AND user_id = $2")
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(state.db.pool())
        .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound("API key not found".into()).into());
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/api-keys/{id}/rotate",
    tag = "API keys",
    operation_id = "rotateApiKey",
    params(
        ("id" = Uuid, Path, description = "API Key ID")
    ),
    responses(
        (status = 200, description = "API key secret rotated", body = ApiKeyCreateResponseDto),
        (status = 404, description = "API key not found")
    )
)]
pub async fn rotate_api_key(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<ApiKeyId>,
) -> HttpResult<Json<ApiKeyCreateResponseDto>> {
    require_permission(&principal, Permission::ApiKeyRotate)?;

    let secret = generate_token();
    let key_hash = sha256_bytes(secret.as_bytes());

    let row = sqlx::query(
        "UPDATE api_keys
            SET key_hash = $3
          WHERE id = $1 AND user_id = $2
         RETURNING id, name, permissions, created_at, updated_at",
    )
    .bind(id.into_inner())
    .bind(principal.user_id.into_inner())
    .bind(&key_hash)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("API key not found".into()))?;

    Ok(Json(ApiKeyCreateResponseDto {
        secret,
        api_key: api_key_dto_from_row(&row),
    }))
}
