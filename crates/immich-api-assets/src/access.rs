use axum::body::Body;
use axum::http::header::{
    ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, CONTENT_TYPE,
};
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use bytes::Bytes;
use immich_api_core::AppState;
use immich_assets::{
    AssetService, AutoStackEngine, FolderViewService, StackService, TimelineService, TrashService,
};
use immich_core::{
    ApiError, ApiResult, AssetId, AssetType, Permission, Principal, ResourceKind, StorageKey,
};
use immich_media::metadata::infer_mime_type;
use immich_storage::{ArchiveBuilder, ResumableUploadService};
use sqlx::Row;
use std::path::Path;
use uuid::Uuid;

pub fn asset_service(state: &AppState) -> AssetService {
    AssetService::new(
        state.db.clone(),
        state.jobs.clone(),
        state.events.clone(),
        state.clock.clone(),
    )
    .with_access(state.access.clone())
}

pub fn trash_service(state: &AppState) -> TrashService {
    TrashService::new(state.db.clone(), state.events.clone(), state.clock.clone())
}

pub fn timeline_service(state: &AppState) -> TimelineService {
    TimelineService::new(state.db.clone(), state.clock.clone())
}

pub fn folder_view_service(state: &AppState) -> FolderViewService {
    FolderViewService::new(state.db.clone())
}

pub fn stack_service(state: &AppState) -> StackService {
    StackService::new(state.db.clone())
}

pub fn auto_stack_engine(state: &AppState) -> AutoStackEngine {
    AutoStackEngine::new(state.db.clone())
}

pub fn upload_service(state: &AppState) -> ResumableUploadService {
    ResumableUploadService::new(
        state.db.clone(),
        state.storage.clone(),
        state.jobs.clone(),
        state.clock.clone(),
        state.config.clone(),
    )
}

pub fn archive_builder(state: &AppState) -> ArchiveBuilder {
    ArchiveBuilder::new(state.storage.clone(), state.config.app.timeouts.clone())
}

#[derive(Debug, Clone)]
pub struct AssetAccessRow {
    pub id: AssetId,
    pub owner_id: Uuid,
    pub asset_type: AssetType,
    pub visibility: String,
    pub original_path: String,
    pub original_file_name: String,
    pub file_size_in_bytes: i64,
    pub is_edited: bool,
    pub is_external: bool,
}

pub async fn load_and_check_asset_readable(
    state: &AppState,
    principal: &Principal,
    asset_id: AssetId,
    permission: Permission,
) -> ApiResult<AssetAccessRow> {
    let row = sqlx::query(
        "SELECT id, owner_id, type, status, visibility, original_path, original_file_name,
                file_size_in_bytes, is_edited, is_external
           FROM assets
          WHERE id = $1 AND status <> 'deleted'",
    )
    .bind(asset_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

    let status: String = row.get("status");
    if status == "partial" {
        return Err(ApiError::NotFound("Asset not found".into()));
    }

    let owner_id: Uuid = row.get("owner_id");
    let visibility: String = row.get("visibility");
    let type_str: String = row.get("type");

    if let Some(ref link) = principal.shared_link {
        if visibility == "locked" {
            return Err(ApiError::NotFound("Asset not found".into()));
        }
        let in_link: bool = match (link.album_id, link.smart_album_id, link.memory_id) {
            (Some(aid), _, _) => {
                sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM album_assets WHERE album_id = $1 AND asset_id = $2)",
                )
                .bind(aid.into_inner())
                .bind(asset_id.into_inner())
                .fetch_one(state.db.pool())
                .await?
            }
            (_, Some(said), _) => {
                sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM smart_album_assets WHERE smart_album_id = $1 AND asset_id = $2)",
                )
                .bind(said.into_inner())
                .bind(asset_id.into_inner())
                .fetch_one(state.db.pool())
                .await?
            }
            (_, _, Some(mid)) => {
                sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM memory_assets WHERE memory_id = $1 AND asset_id = $2)",
                )
                .bind(mid.into_inner())
                .bind(asset_id.into_inner())
                .fetch_one(state.db.pool())
                .await?
            }
            _ => {
                sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM shared_link_assets WHERE shared_link_id = $1 AND asset_id = $2)",
                )
                .bind(link.id.into_inner())
                .bind(asset_id.into_inner())
                .fetch_one(state.db.pool())
                .await?
            }
        };
        if !in_link {
            return Err(ApiError::NotFound("Asset not found".into()));
        }
    } else {
        if !principal.has_permission(permission) {
            return Err(ApiError::Forbidden(format!(
                "missing required permission: {}",
                permission.as_str()
            )));
        }

        if visibility == "locked" {
            if owner_id != principal.user_id.into_inner() || !principal.is_elevated(state.now()) {
                return Err(ApiError::Forbidden(
                    "locked assets require an active PIN-unlocked session".into(),
                ));
            }
        } else if owner_id != principal.user_id.into_inner() {
            let allowed = state
                .access
                .check_access(principal, ResourceKind::Asset, permission, asset_id.into_inner())
                .await?;
            if !allowed {
                if permission == Permission::AssetDownload {
                    let can_read = state
                        .access
                        .check_access(
                            principal,
                            ResourceKind::Asset,
                            Permission::AssetRead,
                            asset_id.into_inner(),
                        )
                        .await?;
                    if can_read {
                        return Err(ApiError::Forbidden(
                            "grant does not allow downloading this asset".into(),
                        ));
                    }
                }
                return Err(ApiError::NotFound("Asset not found or no read access".into()));
            }
        }
    }

    Ok(AssetAccessRow {
        id: AssetId::from_uuid(row.get("id")),
        owner_id,
        asset_type: AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other),
        visibility,
        original_path: row.get("original_path"),
        original_file_name: row.get("original_file_name"),
        file_size_in_bytes: row.get("file_size_in_bytes"),
        is_edited: row.get("is_edited"),
        is_external: row.get("is_external"),
    })
}

pub async fn ensure_asset_writable(
    state: &AppState,
    principal: &Principal,
    asset_id: AssetId,
    permission: Permission,
) -> ApiResult<()> {
    if principal.is_shared_link() {
        return Err(ApiError::Forbidden("shared links cannot modify assets".into()));
    }
    if !principal.has_permission(permission) && !principal.has_permission(Permission::AssetUpdate) {
        return Err(ApiError::Forbidden(format!(
            "missing required permission: {}",
            permission.as_str()
        )));
    }

    let row = sqlx::query(
        "SELECT owner_id, visibility, status FROM assets WHERE id = $1 AND status <> 'deleted'",
    )
    .bind(asset_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("Asset not found".into()))?;

    let status: String = row.get("status");
    if status == "partial" {
        return Err(ApiError::NotFound("Asset not found".into()));
    }

    let owner_id: Uuid = row.get("owner_id");
    if owner_id != principal.user_id.into_inner() {
        return Err(ApiError::NotFound("Asset not found or no write access".into()));
    }
    let vis: String = row.get("visibility");
    if vis == "locked" && !principal.is_elevated(state.now()) {
        return Err(ApiError::Forbidden(
            "locked assets require an active PIN-unlocked session".into(),
        ));
    }
    Ok(())
}

pub async fn ensure_assets_downloadable(
    state: &AppState,
    principal: &Principal,
    asset_ids: &[AssetId],
) -> ApiResult<Vec<AssetAccessRow>> {
    if let Some(ref link) = principal.shared_link {
        if !link.allow_download {
            return Err(ApiError::Forbidden(
                "shared link does not allow downloads".into(),
            ));
        }
    } else if !principal.has_permission(Permission::AssetDownload) {
        return Err(ApiError::Forbidden(
            "missing asset.download permission".into(),
        ));
    }

    if asset_ids.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::with_capacity(asset_ids.len());
    for &id in asset_ids {
        out.push(load_and_check_asset_readable(state, principal, id, Permission::AssetDownload).await?);
    }
    Ok(out)
}

#[derive(Debug, Clone, Copy)]
pub enum ByteRangeSpec {
    StartEnd(u64, u64),
    FromStart(u64),
    Suffix(u64),
}

pub fn parse_http_range_header(header: &str) -> Option<ByteRangeSpec> {
    let raw = header.trim();
    let spec = raw.strip_prefix("bytes=")?;
    if spec.contains(',') {
        // Multi-range not supported; take first range
        let first = spec.split(',').next()?.trim();
        return parse_single_range(first);
    }
    parse_single_range(spec.trim())
}

fn parse_single_range(spec: &str) -> Option<ByteRangeSpec> {
    let (start_str, end_str) = spec.split_once('-')?;
    let start_str = start_str.trim();
    let end_str = end_str.trim();
    if start_str.is_empty() {
        let suffix: u64 = end_str.parse().ok()?;
        if suffix == 0 {
            return None;
        }
        return Some(ByteRangeSpec::Suffix(suffix));
    }
    let start: u64 = start_str.parse().ok()?;
    if end_str.is_empty() {
        Some(ByteRangeSpec::FromStart(start))
    } else {
        let end: u64 = end_str.parse().ok()?;
        if end < start {
            return None;
        }
        Some(ByteRangeSpec::StartEnd(start, end))
    }
}

pub async fn read_storage_bytes(
    state: &AppState,
    path: &str,
    is_external: bool,
) -> ApiResult<Bytes> {
    if is_external && path.starts_with('/') {
        let bytes = tokio::fs::read(path)
            .await
            .map_err(|e| ApiError::NotFound(format!("external asset unreadable: {e}")))?;
        return Ok(Bytes::from(bytes));
    }
    let key = StorageKey::parse(path)?;
    state.storage.get_bytes(&key).await
}

pub async fn serve_storage_with_range(
    state: &AppState,
    path: &str,
    is_external: bool,
    content_type: &str,
    content_disposition: Option<&str>,
    req_headers: &HeaderMap,
) -> ApiResult<Response> {
    let range_hdr = req_headers
        .get(axum::http::header::RANGE)
        .and_then(|v| v.to_str().ok());

    let (total_size, bytes, partial_range) = if is_external && path.starts_with('/') {
        let full = read_storage_bytes(state, path, true).await?;
        let total = full.len() as u64;
        if let Some(rh) = range_hdr {
            let Some((start, end)) = resolve_range(rh, total) else {
                return Ok(range_not_satisfiable(total));
            };
            let slice = full.slice((start as usize)..((end + 1) as usize));
            (total, slice, Some((start, end)))
        } else {
            (total, full, None)
        }
    } else {
        let key = StorageKey::parse(path)?;
        if let Some(rh) = range_hdr {
            let meta = state
                .storage
                .head(&key)
                .await?
                .ok_or_else(|| ApiError::NotFound(format!("object not found: {}", key.as_str())))?;
            let total = meta.size;
            let Some((start, end)) = resolve_range(rh, total) else {
                return Ok(range_not_satisfiable(total));
            };
            let slice = state.storage.get_range(&key, start..(end + 1)).await?;
            (total, slice, Some((start, end)))
        } else {
            let full = state.storage.get_bytes(&key).await?;
            (full.len() as u64, full, None)
        }
    };

    let status = if partial_range.is_some() {
        StatusCode::PARTIAL_CONTENT
    } else {
        StatusCode::OK
    };

    let mut builder = Response::builder()
        .status(status)
        .header(ACCEPT_RANGES, "bytes")
        .header(CONTENT_LENGTH, bytes.len())
        .header(
            CONTENT_TYPE,
            HeaderValue::from_str(content_type)
                .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
        )
        .header(
            HeaderName::from_static("x-content-type-options"),
            HeaderValue::from_static("nosniff"),
        );

    if let Some((start, end)) = partial_range {
        builder = builder.header(
            CONTENT_RANGE,
            format!("bytes {start}-{end}/{total_size}"),
        );
    }
    if let Some(disp) = content_disposition {
        builder = builder.header(
            CONTENT_DISPOSITION,
            HeaderValue::from_str(disp)
                .unwrap_or_else(|_| HeaderValue::from_static("attachment")),
        );
    }

    builder
        .body(Body::from(bytes))
        .map_err(|e| ApiError::Internal(format!("failed to build response: {e}")))
}

fn resolve_range(header: &str, total: u64) -> Option<(u64, u64)> {
    if total == 0 {
        return None;
    }
    let spec = parse_http_range_header(header)?;
    match spec {
        ByteRangeSpec::StartEnd(start, end) => {
            if start >= total {
                return None;
            }
            Some((start, end.min(total - 1)))
        }
        ByteRangeSpec::FromStart(start) => {
            if start >= total {
                return None;
            }
            Some((start, total - 1))
        }
        ByteRangeSpec::Suffix(suffix) => {
            let len = suffix.min(total);
            Some((total - len, total - 1))
        }
    }
}

fn range_not_satisfiable(total: u64) -> Response {
    (
        StatusCode::RANGE_NOT_SATISFIABLE,
        [(CONTENT_RANGE, format!("bytes */{total}"))],
        Body::empty(),
    )
        .into_response()
}

pub fn sanitize_filename(raw: &str) -> String {
    let base = Path::new(raw)
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("file");
    let cleaned: String = base
        .chars()
        .map(|c| match c {
            '/' | '\\' | '\0' | '"' | '\r' | '\n' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();
    let trimmed = cleaned.trim_matches('.').trim();
    if trimmed.is_empty() {
        "file".to_string()
    } else {
        trimmed.to_string()
    }
}

pub fn content_type_for_path(path: &str, fallback: &str) -> String {
    infer_mime_type(Path::new(path)).unwrap_or_else(|| fallback.to_string())
}

pub fn infer_asset_type(mime_type: Option<&str>, file_name: &str) -> AssetType {
    if let Some(m) = mime_type {
        let lower = m.to_ascii_lowercase();
        if lower.starts_with("image/") {
            return AssetType::Image;
        }
        if lower.starts_with("video/") {
            return AssetType::Video;
        }
        if lower.starts_with("audio/") {
            return AssetType::Audio;
        }
    }
    if let Some(ext) = Path::new(file_name).extension().and_then(|e| e.to_str()) {
        match ext.to_ascii_lowercase().as_str() {
            "jpg" | "jpeg" | "png" | "webp" | "gif" | "bmp" | "tiff" | "tif" | "avif"
            | "heic" | "heif" | "dng" | "cr2" | "cr3" | "nef" | "arw" | "raf" | "orf"
            | "rw2" | "pef" | "srw" | "svg" => return AssetType::Image,
            "mp4" | "mov" | "m4v" | "mkv" | "webm" | "avi" | "mts" | "m2ts" | "3gp" => {
                return AssetType::Video
            }
            "mp3" | "wav" | "flac" | "ogg" | "m4a" | "aac" | "opus" => return AssetType::Audio,
            _ => {}
        }
    }
    AssetType::Other
}
