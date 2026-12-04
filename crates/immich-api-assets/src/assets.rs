use crate::access::{
    asset_service, content_type_for_path, ensure_asset_writable, infer_asset_type,
    load_and_check_asset_readable, read_storage_bytes, sanitize_filename, serve_storage_with_range,
    trash_service,
};
use crate::dtos::{
    AssetBulkDeleteDto, AssetBulkUploadCheckDto, AssetBulkUploadCheckResponseDto, AssetEditsDto,
    AssetJobNameDto, AssetJobsDto, AssetMediaUploadSchema, AssetMetadataBulkDeleteDto,
    AssetMetadataBulkResponseDto, AssetMetadataBulkUpsertDto, AssetMetadataResponseDto,
    AssetMetadataUpsertDto, AssetOcrResponseDto, AssetStatisticsQuery, AssetStatisticsResponseDto,
    BulkUpdateAssetsRequestDto, CopyAssetRequestDto, ThumbnailSizeQuery,
    UpdateAssetRequestDto, ViewAssetQuery,
};
use axum::body::Body;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::header::{CACHE_CONTROL, CONTENT_LENGTH, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_assets::{decode_sha1_checksum, AssetMetadataUpsertItem, BulkUploadCheckItem};
use immich_core::dtos::AssetResponseDto;
use immich_core::{
    ApiError, ApiResult, AssetFileType, AssetId, AssetType, DomainEvent, IngestOutcome, Job,
    Permission, StagedUpload, StorageKey,
};
use immich_media::edit::{
    apply_edits_to_image, delete_asset_edits, get_asset_edits as load_asset_edits, save_asset_edits,
    EditOperation,
};
use immich_media::image::{
    decode_and_orient, encode_image, resize_to_max_dim, OutputImageFormat, ResizeAlgorithm,
};
use immich_storage::{sha1_bytes, sha256_bytes};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[utoipa::path(
    post,
    path = "/assets",
    operation_id = "uploadAsset",
    tag = "Assets",
    request_body(content = AssetMediaUploadSchema, content_type = "multipart/form-data"),
    responses(
        (status = 201, description = "Asset uploaded", body = IngestOutcome),
        (status = 200, description = "Duplicate asset", body = IngestOutcome),
    )
)]
pub async fn upload_asset(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    headers: HeaderMap,
    mut multipart: Multipart,
) -> HttpResult<(StatusCode, Json<IngestOutcome>)> {
    if let Some(ref link) = principal.shared_link {
        if !link.allow_upload {
            return Err(ApiError::Forbidden("shared link does not allow uploads".into()).into());
        }
    } else {
        require_permission(&principal, Permission::AssetUpload)?;
    }

    let header_checksum = headers
        .get("x-immich-checksum")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let mut asset_bytes: Option<Bytes> = None;
    let mut file_name: Option<String> = None;
    let mut content_type: Option<String> = None;
    let mut device_asset_id = String::new();
    let mut device_id = String::new();
    let mut file_created_at: Option<DateTime<Utc>> = None;
    let mut file_modified_at: Option<DateTime<Utc>> = None;
    let mut is_favorite = false;
    let mut duration_ms: Option<i32> = None;
    let mut live_photo_video_id: Option<AssetId> = None;
    let mut field_checksum: Option<String> = None;

    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| ApiError::BadRequest(format!("invalid multipart payload: {e}")))?
    {
        let name = field.name().unwrap_or_default().to_string();
        match name.as_str() {
            "assetData" => {
                file_name = field.file_name().map(str::to_string);
                content_type = field.content_type().map(str::to_string);
                let bytes = field.bytes().await.map_err(|e| {
                    let msg = e.to_string();
                    if msg.to_ascii_lowercase().contains("length limit") {
                        ApiError::PayloadTooLarge(format!("upload exceeds body limit: {msg}"))
                    } else {
                        ApiError::BadRequest(format!("failed reading assetData: {msg}"))
                    }
                })?;
                asset_bytes = Some(bytes);
            }
            "deviceAssetId" => {
                device_asset_id = field.text().await.unwrap_or_default();
            }
            "deviceId" => {
                device_id = field.text().await.unwrap_or_default();
            }
            "fileCreatedAt" => {
                let raw = field.text().await.unwrap_or_default();
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    file_created_at = Some(
                        DateTime::parse_from_rfc3339(trimmed)
                            .map_err(|e| {
                                ApiError::BadRequest(format!("invalid fileCreatedAt: {e}"))
                            })?
                            .with_timezone(&Utc),
                    );
                }
            }
            "fileModifiedAt" => {
                let raw = field.text().await.unwrap_or_default();
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    file_modified_at = Some(
                        DateTime::parse_from_rfc3339(trimmed)
                            .map_err(|e| {
                                ApiError::BadRequest(format!("invalid fileModifiedAt: {e}"))
                            })?
                            .with_timezone(&Utc),
                    );
                }
            }
            "isFavorite" => {
                let raw = field.text().await.unwrap_or_default();
                is_favorite = raw.trim().eq_ignore_ascii_case("true") || raw.trim() == "1";
            }
            "duration" => {
                let raw = field.text().await.unwrap_or_default();
                duration_ms = parse_duration_to_ms(raw.trim());
            }
            "livePhotoVideoId" => {
                let raw = field.text().await.unwrap_or_default();
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    live_photo_video_id = Some(
                        trimmed
                            .parse::<AssetId>()
                            .map_err(|e| ApiError::BadRequest(format!("invalid livePhotoVideoId: {e}")))?,
                    );
                }
            }
            "x-immich-checksum" | "checksum" => {
                let raw = field.text().await.unwrap_or_default();
                let trimmed = raw.trim();
                if !trimmed.is_empty() {
                    field_checksum = Some(trimmed.to_string());
                }
            }
            _ => {
                // Consume unknown fields cleanly
                let _ = field.bytes().await;
            }
        }
    }

    let data = asset_bytes.ok_or_else(|| ApiError::BadRequest("missing assetData part".into()))?;
    if data.is_empty() {
        return Err(ApiError::BadRequest("assetData must not be empty".into()).into());
    }

    let checksum_sha1 = sha1_bytes(&data);
    let checksum_sha256 = sha256_bytes(&data);

    if let Some(expected_raw) = header_checksum.or(field_checksum) {
        let expected_sha1 = decode_sha1_checksum(&expected_raw)?;
        if expected_sha1 != checksum_sha1 {
            return Err(ApiError::BadRequest("x-immich-checksum mismatch".into()).into());
        }
    }

    let original_file_name = sanitize_filename(file_name.as_deref().unwrap_or("upload.bin"));
    let asset_type = infer_asset_type(content_type.as_deref(), &original_file_name);
    let now = state.now();
    let created_at = file_created_at.unwrap_or(now);
    let modified_at = file_modified_at.unwrap_or(created_at);
    let file_size_in_bytes = i64::try_from(data.len())
        .map_err(|_| ApiError::PayloadTooLarge("uploaded file exceeds i64 size".into()))?;

    let safe_key_name: String = original_file_name
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_') {
                c
            } else {
                '_'
            }
        })
        .collect();
    let storage_key = StorageKey::parse(&format!(
        "upload/{}/{}-{}",
        principal.user_id,
        Uuid::now_v7(),
        safe_key_name
    ))?;

    state.storage.put_bytes(&storage_key, data).await?;

    let staged = StagedUpload {
        storage_key: storage_key.clone(),
        original_file_name,
        mime_type: content_type,
        asset_type,
        file_size_in_bytes,
        checksum_sha1,
        checksum_sha256,
        device_asset_id,
        device_id,
        file_created_at: created_at,
        file_modified_at: modified_at,
        library_id: None,
        is_favorite,
        duration_ms,
        live_photo_video_id,
    };

    match state.ingest.ingest(&principal, staged).await {
        Ok(outcome) => {
            if outcome.status == "duplicate" {
                let _ = state.storage.delete(&storage_key).await;
                Ok((StatusCode::OK, Json(outcome)))
            } else {
                Ok((StatusCode::CREATED, Json(outcome)))
            }
        }
        Err(e) => {
            let _ = state.storage.delete(&storage_key).await;
            Err(e.into())
        }
    }
}

#[utoipa::path(
    post,
    path = "/assets/bulk-upload-check",
    operation_id = "checkBulkUpload",
    tag = "Assets",
    request_body = AssetBulkUploadCheckDto,
    responses((status = 200, description = "Bulk upload check results", body = AssetBulkUploadCheckResponseDto))
)]
pub async fn check_bulk_upload(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Json(body): Json<AssetBulkUploadCheckDto>,
) -> HttpResult<Json<AssetBulkUploadCheckResponseDto>> {
    let items: Vec<BulkUploadCheckItem> = body.assets.into_iter().map(Into::into).collect();
    let results = asset_service(&state)
        .bulk_upload_check(&principal, &items)
        .await?;
    Ok(Json(AssetBulkUploadCheckResponseDto {
        results: results.into_iter().map(Into::into).collect(),
    }))
}

#[utoipa::path(
    post,
    path = "/assets/jobs",
    operation_id = "runAssetJobs",
    tag = "Assets",
    request_body = AssetJobsDto,
    responses((status = 204, description = "Jobs queued"))
)]
pub async fn run_asset_jobs(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<AssetJobsDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::AssetUpdate)?;
    if body.asset_ids.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }

    let now = state.now();
    let raw_ids: Vec<Uuid> = body.asset_ids.iter().map(|id| id.into_inner()).collect();
    let rows = sqlx::query(
        "SELECT id, visibility FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'",
    )
    .bind(&raw_ids)
    .bind(principal.user_id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    if rows.len() != raw_ids.len() {
        return Err(ApiError::Forbidden("cannot run jobs on assets not owned by caller".into()).into());
    }
    for row in &rows {
        let vis: String = row.get("visibility");
        if vis == "locked" && !principal.is_elevated(now) {
            return Err(ApiError::Forbidden(
                "locked assets require an active PIN-unlocked session".into(),
            )
            .into());
        }
    }

    let mut tx = state.db.begin().await?;
    let mut queues = HashSet::new();
    for &asset_id in &body.asset_ids {
        let job = match body.name {
            AssetJobNameDto::RegenerateThumbnail => Job::GenerateThumbnails {
                asset_id,
                force: true,
            },
            AssetJobNameDto::RefreshMetadata => Job::ExtractMetadata {
                asset_id,
                force: true,
            },
            AssetJobNameDto::RefreshFaces => Job::DetectFaces {
                asset_id,
                force: true,
            },
            AssetJobNameDto::TranscodeVideo => Job::EncodeVideo {
                asset_id,
                force: true,
            },
            AssetJobNameDto::Ocr => Job::OcrExtract {
                asset_id,
                force: true,
            },
            AssetJobNameDto::SmartSearch => Job::SmartSearchEmbed {
                asset_id,
                space_id: None,
                force: true,
            },
            AssetJobNameDto::VlmCaption => Job::VlmCaption {
                asset_id,
                force: true,
            },
        };
        queues.insert(job.queue().as_str());
        state.jobs.enqueue(&mut tx, &job, 0, None).await?;
    }
    tx.commit().await?;

    for q in queues {
        state.jobs.notify_coalesced(q).await;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/assets/statistics",
    operation_id = "getAssetStatistics",
    tag = "Assets",
    params(AssetStatisticsQuery),
    responses((status = 200, description = "Asset statistics", body = AssetStatisticsResponseDto))
)]
pub async fn get_asset_statistics(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<AssetStatisticsQuery>,
) -> HttpResult<Json<AssetStatisticsResponseDto>> {
    let stats = asset_service(&state)
        .get_statistics(&principal, query.into())
        .await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    get,
    path = "/assets/{id}",
    operation_id = "getAssetInfo",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses((status = 200, description = "Asset details", body = AssetResponseDto))
)]
pub async fn get_asset_info(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
) -> HttpResult<Json<AssetResponseDto>> {
    let mut dto = match asset_service(&state).get_asset(&principal, id).await {
        Ok(d) => d,
        Err(ApiError::NotFound(_)) if state.legacy_bridge.is_some() => {
            if let Some(ref bridge) = state.legacy_bridge
                && tokio::time::timeout(
                    std::time::Duration::from_secs(5),
                    bridge.sync_asset_by_id(id),
                )
                .await
                .ok()
                .and_then(|r| r.ok())
                .unwrap_or(false)
            {
                asset_service(&state).get_asset(&principal, id).await?
            } else {
                return Err(ApiError::NotFound("Asset not found".into()).into());
            }
        }
        Err(e) => return Err(e.into()),
    };
    if !can_principal_see_asset_exif(&state, &principal, id, dto.owner_id).await? {
        dto.exif_info = None;
    }
    Ok(Json(dto))
}

async fn can_principal_see_asset_exif(
    state: &AppState,
    principal: &immich_core::Principal,
    asset_id: AssetId,
    owner_id: immich_core::UserId,
) -> immich_core::ApiResult<bool> {
    if principal.is_shared_link() {
        return Ok(principal.show_exif());
    }
    if owner_id == principal.user_id {
        return Ok(true);
    }
    let uid = principal.user_id.into_inner();
    let now = state.now();
    // Partners always inherit EXIF; otherwise require at least one active album/asset grant with can_see_exif = true
    let allowed: bool = sqlx::query_scalar(
        "SELECT
            EXISTS(SELECT 1 FROM v_partners WHERE shared_by_id = $2 AND shared_with_id = $3)
            OR EXISTS(
                SELECT 1 FROM resource_grants rg
                 WHERE rg.can_see_exif = true
                   AND (rg.expires_at IS NULL OR rg.expires_at > $4)
                   AND (
                       rg.asset_id = $1
                       OR rg.album_id IN (SELECT album_id FROM album_assets WHERE asset_id = $1)
                   )
                   AND (
                       rg.grantee_user_id = $3
                       OR EXISTS (
                           SELECT 1 FROM user_group_members ugm
                           JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                           WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $3
                       )
                   )
            )",
    )
    .bind(asset_id.into_inner())
    .bind(owner_id.into_inner())
    .bind(uid)
    .bind(now)
    .fetch_one(state.db.pool())
    .await?;
    Ok(allowed)
}

#[utoipa::path(
    put,
    path = "/assets/{id}",
    operation_id = "updateAsset",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    request_body = UpdateAssetRequestDto,
    responses((status = 200, description = "Updated asset", body = AssetResponseDto))
)]
pub async fn update_asset(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AssetId>,
    Json(body): Json<UpdateAssetRequestDto>,
) -> HttpResult<Json<AssetResponseDto>> {
    let dto = asset_service(&state)
        .update_asset(&principal, id, body.into())
        .await?;
    Ok(Json(dto))
}

#[utoipa::path(
    put,
    path = "/assets",
    operation_id = "updateAssets",
    tag = "Assets",
    request_body = BulkUpdateAssetsRequestDto,
    responses((status = 204, description = "Assets updated"))
)]
pub async fn update_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<BulkUpdateAssetsRequestDto>,
) -> HttpResult<StatusCode> {
    asset_service(&state)
        .update_assets_bulk(&principal, body.into())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/assets",
    operation_id = "deleteAssets",
    tag = "Assets",
    request_body = AssetBulkDeleteDto,
    responses((status = 204, description = "Assets deleted or moved to trash"))
)]
pub async fn delete_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<AssetBulkDeleteDto>,
) -> HttpResult<StatusCode> {
    if body.force == Some(true) {
        require_permission(&principal, Permission::AssetDelete)?;
        if body.ids.is_empty() {
            return Ok(StatusCode::NO_CONTENT);
        }

        let now = state.now();
        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = body.ids.iter().map(|id| id.into_inner()).collect();
        let mut tx = state.db.begin().await?;

        sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(owner_id)
            .fetch_optional(tx.as_conn())
            .await?;

        let rows = sqlx::query(
            "SELECT id, visibility, original_path, file_size_in_bytes, is_external
               FROM assets
              WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'
              FOR UPDATE",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.len() != raw_ids.len() {
            return Err(
                ApiError::Forbidden("cannot delete assets not owned by caller".into()).into(),
            );
        }

        let mut storage_keys = Vec::new();
        let mut freed_bytes: i64 = 0;
        for row in &rows {
            let vis: String = row.get("visibility");
            if vis == "locked" && !principal.is_elevated(now) {
                return Err(ApiError::Forbidden(
                    "deleting locked assets requires an active PIN-unlocked session".into(),
                )
                .into());
            }
            let size: i64 = row.get("file_size_in_bytes");
            let is_external: bool = row.get("is_external");
            let orig_path: String = row.get("original_path");
            freed_bytes = freed_bytes.saturating_add(size);
            if !is_external && !orig_path.is_empty() {
                storage_keys.push(orig_path);
            }
        }

        let derived_paths: Vec<String> =
            sqlx::query_scalar("SELECT path FROM asset_files WHERE asset_id = ANY($1)")
                .bind(&raw_ids)
                .fetch_all(tx.as_conn())
                .await?;
        storage_keys.extend(derived_paths);

        sqlx::query("DELETE FROM stacks WHERE primary_asset_id = ANY($1)")
            .bind(&raw_ids)
            .execute(tx.as_conn())
            .await?;

        sqlx::query("DELETE FROM assets WHERE id = ANY($1) AND owner_id = $2")
            .bind(&raw_ids)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;

        sqlx::query(
            "UPDATE users
                SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
              WHERE id = $1",
        )
        .bind(owner_id)
        .bind(freed_bytes)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        for path in storage_keys {
            if let Ok(key) = StorageKey::parse(&path) {
                let _ = state.storage.delete(&key).await;
            }
        }

        state
            .events
            .publish(DomainEvent::AssetDeleted {
                asset_ids: body.ids,
                owner_id: principal.user_id,
            })
            .await?;
    } else {
        trash_service(&state)
            .soft_delete_assets(&principal, &body.ids)
            .await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/assets/copy",
    operation_id = "copyAsset",
    tag = "Assets",
    request_body = CopyAssetRequestDto,
    responses((status = 204, description = "Asset attributes copied"))
)]
pub async fn copy_asset(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CopyAssetRequestDto>,
) -> HttpResult<StatusCode> {
    asset_service(&state)
        .copy_asset(&principal, body.into())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/assets/{id}/original",
    operation_id = "downloadAsset",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses(
        (status = 200, description = "Original asset binary"),
        (status = 206, description = "Partial content"),
    )
)]
pub async fn download_asset(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    if let Some(ref link) = principal.shared_link
        && !link.allow_download
    {
        return Err(ApiError::Forbidden("shared link does not allow downloads".into()).into());
    }

    let asset =
        load_and_check_asset_readable(&state, &principal, id, Permission::AssetDownload).await?;
    let ctype = content_type_for_path(&asset.original_file_name, "application/octet-stream");
    let safe_name = sanitize_filename(&asset.original_file_name);
    let disp = format!("attachment; filename=\"{safe_name}\"");

    Ok(serve_storage_with_range(
        &state,
        &asset.original_path,
        asset.is_external,
        &ctype,
        Some(&disp),
        &headers,
    )
    .await?)
}

#[utoipa::path(
    get,
    path = "/assets/{id}/thumbnail",
    operation_id = "viewAsset",
    tag = "Assets",
    params(
        ("id" = Uuid, Path, description = "Asset ID"),
        ViewAssetQuery
    ),
    responses((status = 200, description = "Thumbnail / preview image"))
)]
pub async fn view_asset(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
    Query(query): Query<ViewAssetQuery>,
) -> HttpResult<Response> {
    let asset =
        load_and_check_asset_readable(&state, &principal, id, Permission::AssetView).await?;
    let size = query.size.unwrap_or_default();
    let (file_type, max_dim) = match size {
        ThumbnailSizeQuery::Thumbnail => (AssetFileType::Thumbnail, 250u32),
        ThumbnailSizeQuery::Preview => (AssetFileType::Preview, 1440u32),
        ThumbnailSizeQuery::Fullsize => (AssetFileType::Fullsize, 2160u32),
    };

    let want_edited = query.edited.unwrap_or(asset.is_edited);
    let file_row = sqlx::query(
        "SELECT path, is_edited
           FROM asset_files
          WHERE asset_id = $1 AND type = $2
          ORDER BY (is_edited = $3) DESC, is_edited DESC
          LIMIT 1",
    )
    .bind(id.into_inner())
    .bind(file_type.as_str())
    .bind(want_edited)
    .fetch_optional(state.db.pool())
    .await?;

    if let Some(row) = file_row {
        let row_is_edited: bool = row.get("is_edited");
        if row_is_edited == want_edited {
            let path: String = row.get("path");
            if let Ok(key) = StorageKey::parse(&path)
                && let Ok(bytes) = state.storage.get_bytes(&key).await
            {
                let ctype = content_type_for_path(&path, "image/webp");
                return Ok(build_image_response(bytes, &ctype)?);
            }
        }
    }

    // On-demand fallback for images before background thumbnail generation finishes
    if asset.asset_type == AssetType::Image {
        let orig_bytes =
            read_storage_bytes(&state, &asset.original_path, asset.is_external).await?;
        let edits = if want_edited && asset.is_edited {
            load_asset_edits(&state.db, id).await?
        } else {
            Vec::new()
        };

        let rendered = tokio::task::spawn_blocking(move || -> ApiResult<Bytes> {
            let decoded = decode_and_orient(&orig_bytes, None)?;
            let img = if edits.is_empty() {
                decoded.image
            } else {
                apply_edits_to_image(decoded.image, &edits)?
            };
            let resized = resize_to_max_dim(&img, max_dim, ResizeAlgorithm::Lanczos3)?;
            encode_image(&resized, OutputImageFormat::Webp)
        })
        .await
        .map_err(|e| ApiError::Internal(format!("thumbnail render task panicked: {e}")))??;

        return Ok(build_image_response(rendered, "image/webp")?);
    }

    Err(ApiError::NotFound("thumbnail not found".into()).into())
}

#[utoipa::path(
    get,
    path = "/assets/{id}/video/playback",
    operation_id = "playAssetVideo",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses(
        (status = 200, description = "Video stream"),
        (status = 206, description = "Partial video stream"),
    )
)]
pub async fn play_asset_video(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    let asset =
        load_and_check_asset_readable(&state, &principal, id, Permission::AssetView).await?;

    let encoded_path: Option<String> = sqlx::query_scalar(
        "SELECT path
           FROM asset_files
          WHERE asset_id = $1 AND type = 'encoded_video'
          ORDER BY is_edited DESC
          LIMIT 1",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?;

    let (target_path, is_external) = match encoded_path {
        Some(p) => (p, false),
        None => (asset.original_path, asset.is_external),
    };
    let ctype = content_type_for_path(&target_path, "video/mp4");

    Ok(serve_storage_with_range(
        &state,
        &target_path,
        is_external,
        &ctype,
        None,
        &headers,
    )
    .await?)
}

#[utoipa::path(
    get,
    path = "/assets/{id}/edits",
    operation_id = "getAssetEdits",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses((status = 200, description = "Non-destructive edit stack", body = AssetEditsDto))
)]
pub async fn get_asset_edits(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AssetId>,
) -> HttpResult<Json<AssetEditsDto>> {
    load_and_check_asset_readable(&state, &principal, id, Permission::AssetEditGet).await?;
    let ops = load_asset_edits(&state.db, id).await?;
    Ok(Json(AssetEditsDto {
        edits: ops.into_iter().map(Into::into).collect(),
    }))
}

#[utoipa::path(
    put,
    path = "/assets/{id}/edits",
    operation_id = "editAsset",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    request_body = AssetEditsDto,
    responses((status = 200, description = "Saved non-destructive edit stack", body = AssetEditsDto))
)]
pub async fn edit_asset(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AssetId>,
    Json(body): Json<AssetEditsDto>,
) -> HttpResult<Json<AssetEditsDto>> {
    ensure_asset_writable(&state, &principal, id, Permission::AssetEditCreate).await?;
    let ops: Vec<EditOperation> = body.edits.into_iter().map(Into::into).collect();
    let saved = save_asset_edits(&state.db, id, &ops).await?;
    Ok(Json(AssetEditsDto {
        edits: saved.into_iter().map(|r| r.operation.into()).collect(),
    }))
}

#[utoipa::path(
    delete,
    path = "/assets/{id}/edits",
    operation_id = "removeAssetEdits",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses((status = 204, description = "Edits removed"))
)]
pub async fn remove_asset_edits(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AssetId>,
) -> HttpResult<StatusCode> {
    ensure_asset_writable(&state, &principal, id, Permission::AssetEditDelete).await?;
    delete_asset_edits(&state.db, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/assets/{id}/metadata",
    operation_id = "getAssetMetadata",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses((status = 200, description = "Asset metadata key-values", body = Vec<AssetMetadataResponseDto>))
)]
pub async fn get_asset_metadata(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
) -> HttpResult<Json<Vec<AssetMetadataResponseDto>>> {
    let items = asset_service(&state)
        .get_all_metadata(&principal, id)
        .await?;
    Ok(Json(items.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    put,
    path = "/assets/{id}/metadata",
    operation_id = "updateAssetMetadata",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    request_body = AssetMetadataUpsertDto,
    responses((status = 200, description = "Updated metadata entries", body = Vec<AssetMetadataResponseDto>))
)]
pub async fn update_asset_metadata(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<AssetId>,
    Json(body): Json<AssetMetadataUpsertDto>,
) -> HttpResult<Json<Vec<AssetMetadataResponseDto>>> {
    let items: Vec<AssetMetadataUpsertItem> = body.items.into_iter().map(Into::into).collect();
    let updated = asset_service(&state)
        .bulk_upsert_metadata(&principal, id, &items)
        .await?;
    Ok(Json(updated.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/assets/{id}/metadata/{key}",
    operation_id = "getAssetMetadataByKey",
    tag = "Assets",
    params(
        ("id" = Uuid, Path, description = "Asset ID"),
        ("key" = String, Path, description = "Metadata key")
    ),
    responses((status = 200, description = "Metadata entry", body = AssetMetadataResponseDto))
)]
pub async fn get_asset_metadata_by_key(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path((id, key)): Path<(AssetId, String)>,
) -> HttpResult<Json<AssetMetadataResponseDto>> {
    let item = asset_service(&state)
        .get_metadata_by_key(&principal, id, &key)
        .await?;
    Ok(Json(item.into()))
}

#[utoipa::path(
    delete,
    path = "/assets/{id}/metadata/{key}",
    operation_id = "deleteAssetMetadata",
    tag = "Assets",
    params(
        ("id" = Uuid, Path, description = "Asset ID"),
        ("key" = String, Path, description = "Metadata key")
    ),
    responses((status = 204, description = "Metadata key deleted"))
)]
pub async fn delete_asset_metadata(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, key)): Path<(AssetId, String)>,
) -> HttpResult<StatusCode> {
    asset_service(&state)
        .delete_metadata(&principal, id, &key)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/assets/metadata",
    operation_id = "updateBulkAssetMetadata",
    tag = "Assets",
    request_body = AssetMetadataBulkUpsertDto,
    responses((status = 200, description = "Bulk metadata updated", body = Vec<AssetMetadataBulkResponseDto>))
)]
pub async fn update_bulk_asset_metadata(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<AssetMetadataBulkUpsertDto>,
) -> HttpResult<Json<Vec<AssetMetadataBulkResponseDto>>> {
    if body.items.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let mut grouped: HashMap<AssetId, Vec<AssetMetadataUpsertItem>> = HashMap::new();
    for item in body.items {
        if item.key.trim().is_empty() {
            return Err(ApiError::BadRequest("metadata key cannot be empty".into()).into());
        }
        grouped
            .entry(item.asset_id)
            .or_default()
            .push(AssetMetadataUpsertItem {
                key: item.key,
                value: item.value,
            });
    }

    // Validate write access for every asset before mutating any row
    for &asset_id in grouped.keys() {
        ensure_asset_writable(&state, &principal, asset_id, Permission::AssetUpdate).await?;
    }

    let svc = asset_service(&state);
    let mut out = Vec::new();
    for (asset_id, items) in grouped {
        let saved = svc
            .bulk_upsert_metadata(&principal, asset_id, &items)
            .await?;
        for entry in saved {
            out.push(AssetMetadataBulkResponseDto {
                asset_id,
                key: entry.key,
                value: entry.value,
                updated_at: entry.updated_at,
            });
        }
    }

    Ok(Json(out))
}

#[utoipa::path(
    delete,
    path = "/assets/metadata",
    operation_id = "deleteBulkAssetMetadata",
    tag = "Assets",
    request_body = AssetMetadataBulkDeleteDto,
    responses((status = 204, description = "Bulk metadata deleted"))
)]
pub async fn delete_bulk_asset_metadata(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<AssetMetadataBulkDeleteDto>,
) -> HttpResult<StatusCode> {
    if body.items.is_empty() {
        return Ok(StatusCode::NO_CONTENT);
    }

    let mut grouped: HashMap<AssetId, Vec<String>> = HashMap::new();
    for item in body.items {
        grouped.entry(item.asset_id).or_default().push(item.key);
    }

    for &asset_id in grouped.keys() {
        ensure_asset_writable(&state, &principal, asset_id, Permission::AssetUpdate).await?;
    }

    let svc = asset_service(&state);
    for (asset_id, keys) in grouped {
        svc.bulk_delete_metadata(&principal, asset_id, &keys).await?;
    }

    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/assets/{id}/ocr",
    operation_id = "getAssetOcr",
    tag = "Assets",
    params(("id" = Uuid, Path, description = "Asset ID")),
    responses((status = 200, description = "OCR bounding boxes and text", body = Vec<AssetOcrResponseDto>))
)]
pub async fn get_asset_ocr(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
) -> HttpResult<Json<Vec<AssetOcrResponseDto>>> {
    let asset = load_and_check_asset_readable(&state, &principal, id, Permission::AssetRead).await?;

    if !can_principal_see_asset_exif(&state, &principal, id, immich_core::UserId::from_uuid(asset.owner_id)).await? {
        return Ok(Json(Vec::new()));
    }

    let rows = sqlx::query(
        "SELECT id, asset_id, x1, y1, x2, y2, x3, y3, x4, y4,
                box_score, text_score, text, language
           FROM asset_ocr
          WHERE asset_id = $1 AND is_visible = true
          ORDER BY id ASC",
    )
    .bind(id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    let out = rows
        .into_iter()
        .map(|r| AssetOcrResponseDto {
            id: r.get("id"),
            asset_id: AssetId::from_uuid(r.get("asset_id")),
            x1: r.get("x1"),
            y1: r.get("y1"),
            x2: r.get("x2"),
            y2: r.get("y2"),
            x3: r.get("x3"),
            y3: r.get("y3"),
            x4: r.get("x4"),
            y4: r.get("y4"),
            box_score: r.get("box_score"),
            text_score: r.get("text_score"),
            text: r.get("text"),
            language: r.get("language"),
        })
        .collect();

    Ok(Json(out))
}

fn build_image_response(bytes: Bytes, content_type: &str) -> ApiResult<Response> {
    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_LENGTH, bytes.len())
        .header(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type)
                .unwrap_or_else(|_| HeaderValue::from_static("image/webp")),
        )
        .header(
            HeaderName::from_static("x-content-type-options"),
            HeaderValue::from_static("nosniff"),
        )
        .header(CACHE_CONTROL, "private, max-age=31536000")
        .body(Body::from(bytes))
        .map_err(|e| ApiError::Internal(format!("failed to build image response: {e}")))
}

fn parse_duration_to_ms(raw: &str) -> Option<i32> {
    if raw.is_empty() {
        return None;
    }
    if let Ok(ms) = raw.parse::<i32>() {
        return Some(ms.max(0));
    }
    // Parse "HH:MM:SS.mmm" or "MM:SS.mmm"
    let parts: Vec<&str> = raw.split(':').collect();
    match parts.as_slice() {
        [h, m, s] => {
            let hours: f64 = h.parse().ok()?;
            let mins: f64 = m.parse().ok()?;
            let secs: f64 = s.parse().ok()?;
            Some(((hours * 3600.0 + mins * 60.0 + secs) * 1000.0).round() as i32)
        }
        [m, s] => {
            let mins: f64 = m.parse().ok()?;
            let secs: f64 = s.parse().ok()?;
            Some(((mins * 60.0 + secs) * 1000.0).round() as i32)
        }
        _ => None,
    }
}
