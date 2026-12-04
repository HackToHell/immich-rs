use crate::access::{
    asset_service, content_type_for_path, load_and_check_asset_readable, sanitize_filename,
    serve_storage_with_range,
};
use crate::dtos::{AssetFileResponseDto, SearchAssetFilesQuery};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, AssetFileType, AssetId, Permission, StorageKey};
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

#[utoipa::path(
    get,
    path = "/asset-files",
    operation_id = "searchAssetFiles",
    tag = "Asset files",
    params(SearchAssetFilesQuery),
    responses((status = 200, description = "Matching asset files", body = Vec<AssetFileResponseDto>))
)]
pub async fn search_asset_files(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<SearchAssetFilesQuery>,
) -> HttpResult<Json<Vec<AssetFileResponseDto>>> {
    require_permission(&principal, Permission::AssetFileRead)?;

    if let Some(asset_id) = query.asset_id {
        let mut files = asset_service(&state)
            .list_asset_files(&principal, asset_id)
            .await?;
        if let Some(ft) = query.file_type {
            files.retain(|f| f.file_type == ft);
        }
        if let Some(edited) = query.is_edited {
            files.retain(|f| f.is_edited == edited);
        }
        return Ok(Json(files.into_iter().map(Into::into).collect()));
    }

    let elevated = principal.is_elevated(state.now());
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT af.id, af.asset_id, af.type, af.path, af.is_edited,
                af.is_progressive, af.is_transparent, af.file_size_in_bytes,
                af.created_at, af.updated_at
           FROM asset_files af
           JOIN assets a ON a.id = af.asset_id
          WHERE a.owner_id = ",
    );
    qb.push_bind(principal.user_id.into_inner());
    qb.push(" AND a.status <> 'deleted'");
    if !elevated {
        qb.push(" AND a.visibility <> 'locked'");
    }
    if let Some(ft) = query.file_type {
        qb.push(" AND af.type = ").push_bind(ft.as_str());
    }
    if let Some(edited) = query.is_edited {
        qb.push(" AND af.is_edited = ").push_bind(edited);
    }
    qb.push(" ORDER BY af.created_at DESC, af.id ASC");

    let rows = qb.build().fetch_all(state.db.pool()).await?;
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let type_str: String = r.get("type");
        let file_type = match type_str.as_str() {
            "fullsize" => AssetFileType::Fullsize,
            "preview" => AssetFileType::Preview,
            "thumbnail" => AssetFileType::Thumbnail,
            "sidecar" => AssetFileType::Sidecar,
            "encoded_video" => AssetFileType::EncodedVideo,
            other => {
                return Err(ApiError::Internal(format!("unknown asset_files.type: {other}")).into());
            }
        };
        out.push(AssetFileResponseDto {
            id: r.get("id"),
            asset_id: AssetId::from_uuid(r.get("asset_id")),
            file_type,
            path: r.get("path"),
            is_edited: r.get("is_edited"),
            is_progressive: r.get("is_progressive"),
            is_transparent: r.get("is_transparent"),
            file_size_in_bytes: r.get("file_size_in_bytes"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
        });
    }

    Ok(Json(out))
}

#[utoipa::path(
    get,
    path = "/asset-files/{id}",
    operation_id = "getAssetFile",
    tag = "Asset files",
    params(("id" = Uuid, Path, description = "Asset file ID")),
    responses((status = 200, description = "Asset file details", body = AssetFileResponseDto))
)]
pub async fn get_asset_file(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<AssetFileResponseDto>> {
    require_permission(&principal, Permission::AssetFileRead)?;

    let row = sqlx::query(
        "SELECT id, asset_id, type, path, is_edited, is_progressive, is_transparent,
                file_size_in_bytes, created_at, updated_at
           FROM asset_files
          WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("Asset file not found".into()))?;

    let asset_id = AssetId::from_uuid(row.get("asset_id"));
    load_and_check_asset_readable(&state, &principal, asset_id, Permission::AssetFileRead).await?;

    let type_str: String = row.get("type");
    let file_type = match type_str.as_str() {
        "fullsize" => AssetFileType::Fullsize,
        "preview" => AssetFileType::Preview,
        "thumbnail" => AssetFileType::Thumbnail,
        "sidecar" => AssetFileType::Sidecar,
        "encoded_video" => AssetFileType::EncodedVideo,
        other => {
            return Err(ApiError::Internal(format!("unknown asset_files.type: {other}")).into());
        }
    };

    Ok(Json(AssetFileResponseDto {
        id: row.get("id"),
        asset_id,
        file_type,
        path: row.get("path"),
        is_edited: row.get("is_edited"),
        is_progressive: row.get("is_progressive"),
        is_transparent: row.get("is_transparent"),
        file_size_in_bytes: row.get("file_size_in_bytes"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }))
}

#[utoipa::path(
    get,
    path = "/asset-files/{id}/download",
    operation_id = "downloadAssetFile",
    tag = "Asset files",
    params(("id" = Uuid, Path, description = "Asset file ID")),
    responses(
        (status = 200, description = "Asset file binary"),
        (status = 206, description = "Partial content"),
    )
)]
pub async fn download_asset_file(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::AssetFileDownload)?;

    let row = sqlx::query("SELECT asset_id, path FROM asset_files WHERE id = $1")
        .bind(id)
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Asset file not found".into()))?;

    let asset_id = AssetId::from_uuid(row.get("asset_id"));
    let path: String = row.get("path");
    load_and_check_asset_readable(&state, &principal, asset_id, Permission::AssetFileDownload)
        .await?;

    let ctype = content_type_for_path(&path, "application/octet-stream");
    let safe_name = sanitize_filename(&path);
    let disp = format!("attachment; filename=\"{safe_name}\"");

    Ok(serve_storage_with_range(&state, &path, false, &ctype, Some(&disp), &headers).await?)
}

#[utoipa::path(
    delete,
    path = "/asset-files/{id}",
    operation_id = "deleteAssetFile",
    tag = "Asset files",
    params(("id" = Uuid, Path, description = "Asset file ID")),
    responses((status = 204, description = "Asset file deleted"))
)]
pub async fn delete_asset_file(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::AssetFileDelete)?;

    let asset_id: Uuid = sqlx::query_scalar("SELECT asset_id FROM asset_files WHERE id = $1")
        .bind(id)
        .fetch_optional(state.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Asset file not found".into()))?;

    let deleted_path = asset_service(&state)
        .delete_asset_file(&principal, AssetId::from_uuid(asset_id), id)
        .await?;

    if let Ok(key) = StorageKey::parse(&deleted_path) {
        let _ = state.storage.delete(&key).await;
    }

    Ok(StatusCode::NO_CONTENT)
}
