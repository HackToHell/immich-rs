use crate::access::{archive_builder, ensure_assets_downloadable, read_storage_bytes};
use crate::dtos::{DownloadArchiveDto, DownloadInfoDto, DownloadInfoResponseDto};
use axum::body::Body;
use axum::extract::State;
use axum::http::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use immich_api_core::{AppState, AuthOrSharedLink, HttpResult};
use immich_core::{ApiError, AssetId, Permission, ResourceKind, StorageKey};
use immich_storage::ArchiveEntry;
use uuid::Uuid;

#[utoipa::path(
    post,
    path = "/download/info",
    operation_id = "getDownloadInfo",
    tag = "Download",
    request_body = DownloadInfoDto,
    responses((status = 200, description = "Archive download plan", body = DownloadInfoResponseDto))
)]
pub async fn get_download_info(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Json(body): Json<DownloadInfoDto>,
) -> HttpResult<Json<DownloadInfoResponseDto>> {
    let target_ids = resolve_download_asset_ids(&state, &principal, &body).await?;
    let authorized_rows = ensure_assets_downloadable(&state, &principal, &target_ids).await?;

    let mut entries = Vec::with_capacity(authorized_rows.len());
    for row in authorized_rows {
        let storage_key = StorageKey::parse(&row.original_path)?;
        let size_hint = if row.file_size_in_bytes > 0 {
            Some(row.file_size_in_bytes as u64)
        } else {
            None
        };
        entries.push(ArchiveEntry {
            archive_filename: row.original_file_name,
            storage_key,
            asset_id: Some(row.id),
            size_hint,
        });
    }

    let plan = archive_builder(&state)
        .plan_archives(entries, body.archive_size.unwrap_or(0))
        .await?;
    Ok(Json(plan.into()))
}

#[utoipa::path(
    post,
    path = "/download/archive",
    operation_id = "downloadArchive",
    tag = "Download",
    request_body = DownloadArchiveDto,
    responses((status = 200, description = "ZIP archive", content_type = "application/zip"))
)]
pub async fn download_archive(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Json(body): Json<DownloadArchiveDto>,
) -> HttpResult<Response> {
    if body.asset_ids.is_empty() {
        return Err(ApiError::BadRequest("assetIds must not be empty".into()).into());
    }

    let authorized_rows = ensure_assets_downloadable(&state, &principal, &body.asset_ids).await?;
    let mut raw_entries = Vec::with_capacity(authorized_rows.len());
    for row in authorized_rows {
        let bytes = read_storage_bytes(&state, &row.original_path, row.is_external).await?;
        raw_entries.push((row.original_file_name, bytes));
    }

    let zip_bytes = archive_builder(&state)
        .build_zip_from_raw(raw_entries)
        .await?;
    let resp = Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, HeaderValue::from_static("application/zip"))
        .header(
            CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment; filename=\"immich-archive.zip\""),
        )
        .header(
            HeaderName::from_static("x-content-type-options"),
            HeaderValue::from_static("nosniff"),
        )
        .header(CONTENT_LENGTH, zip_bytes.len())
        .body(Body::from(zip_bytes))
        .map_err(|e| ApiError::Internal(format!("failed to build zip response: {e}")))?;

    Ok(resp)
}

async fn resolve_download_asset_ids(
    state: &AppState,
    principal: &immich_core::Principal,
    body: &DownloadInfoDto,
) -> Result<Vec<AssetId>, immich_api_core::HttpError> {
    if let Some(ref ids) = body.asset_ids {
        return Ok(ids.clone());
    }
    if let Some(album_id) = body.album_id {
        if let Some(ref link) = principal.shared_link {
            if link.album_id != Some(album_id) {
                return Err(ApiError::NotFound("Album not found".into()).into());
            }
        } else {
            let allowed = state
                .access
                .check_access(
                    principal,
                    ResourceKind::Album,
                    Permission::AlbumDownload,
                    album_id.into_inner(),
                )
                .await?;
            if !allowed {
                return Err(ApiError::NotFound("Album not found or no access".into()).into());
            }
        }

        let ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT a.id
               FROM album_assets aa
               JOIN assets a ON a.id = aa.asset_id
              WHERE aa.album_id = $1
                AND a.status = 'active'
                AND a.visibility <> 'locked'
              ORDER BY a.local_date_time ASC, a.id ASC",
        )
        .bind(album_id.into_inner())
        .fetch_all(state.db.pool())
        .await?;
        return Ok(ids.into_iter().map(AssetId::from_uuid).collect());
    }

    Ok(Vec::new())
}
