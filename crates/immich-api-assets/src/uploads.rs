use crate::access::upload_service;
use crate::dtos::{
    CompleteUploadResponseDto, InitiateUploadBodyDto, UploadSessionResponseDto,
};
use axum::extract::{Path, State};
use axum::http::header::LOCATION;
use axum::http::{HeaderMap, HeaderName, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use base64::Engine;
use bytes::Bytes;
use chrono::Duration;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, HttpResult};
use immich_core::{ApiError, Permission, UploadSessionId};
use immich_storage::{InitiateUploadRequest, UploadProtocol};

#[utoipa::path(
    post,
    path = "/uploads",
    operation_id = "initiateUpload",
    tag = "Uploads",
    request_body(content = Option<InitiateUploadBodyDto>, description = "RUFH/TUS upload initiation"),
    responses((status = 201, description = "Upload session created", body = UploadSessionResponseDto))
)]
pub async fn initiate_upload(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    headers: HeaderMap,
    body: Bytes,
) -> HttpResult<Response> {
    if let Some(ref link) = principal.shared_link {
        if !link.allow_upload {
            return Err(ApiError::Forbidden("shared link does not allow uploads".into()).into());
        }
    } else {
        require_permission(&principal, Permission::AssetUpload)?;
    }

    let is_tus_hdr = headers.get("tus-resumable").is_some();
    let header_len = parse_i64_header(&headers, "upload-length")?;
    let header_digest = header_str(&headers, "repr-digest");
    let tus_meta = header_str(&headers, "upload-metadata").map(|m| parse_tus_metadata(&m));

    let body_dto: Option<InitiateUploadBodyDto> = if body.iter().all(|b| b.is_ascii_whitespace()) {
        None
    } else {
        Some(
            serde_json::from_slice(&body)
                .map_err(|e| ApiError::BadRequest(format!("invalid upload JSON body: {e}")))?,
        )
    };

    let req = if let Some(dto) = body_dto {
        let upload_length = dto
            .upload_length
            .or(header_len)
            .ok_or_else(|| ApiError::BadRequest("uploadLength or Upload-Length header required".into()))?;
        let protocol = dto
            .protocol
            .map(Into::into)
            .unwrap_or(if is_tus_hdr {
                UploadProtocol::Tus
            } else {
                UploadProtocol::Rufh
            });
        InitiateUploadRequest {
            original_file_name: dto.original_file_name,
            mime_type: dto.mime_type,
            upload_length,
            protocol,
            shared_link_id: principal.shared_link.as_ref().map(|l| l.id),
            expected_repr_digest: dto.expected_repr_digest.or(header_digest),
            asset_type: dto.asset_type,
            device_asset_id: dto.device_asset_id,
            device_id: dto.device_id,
            file_created_at: dto.file_created_at,
            file_modified_at: dto.file_modified_at,
            is_favorite: dto.is_favorite,
            duration_ms: dto.duration_ms,
            metadata_json: dto.metadata_json,
            ttl: dto.ttl_seconds.map(Duration::seconds),
        }
    } else {
        let upload_length = header_len.ok_or_else(|| {
            ApiError::BadRequest("Upload-Length header is required for header-only upload initiation".into())
        })?;
        let meta = tus_meta.unwrap_or_default();
        let original_file_name = meta
            .iter()
            .find(|(k, _)| k == "filename" || k == "originalFileName")
            .map(|(_, v)| v.clone())
            .unwrap_or_else(|| "upload.bin".to_string());
        let mime_type = meta
            .iter()
            .find(|(k, _)| k == "filetype" || k == "mimeType")
            .map(|(_, v)| v.clone());
        InitiateUploadRequest {
            original_file_name,
            mime_type,
            upload_length,
            protocol: if is_tus_hdr {
                UploadProtocol::Tus
            } else {
                UploadProtocol::Rufh
            },
            shared_link_id: principal.shared_link.as_ref().map(|l| l.id),
            expected_repr_digest: header_digest,
            asset_type: None,
            device_asset_id: None,
            device_id: None,
            file_created_at: None,
            file_modified_at: None,
            is_favorite: None,
            duration_ms: None,
            metadata_json: None,
            ttl: None,
        }
    };

    let info = upload_service(&state)
        .initiate_upload(principal.user_id, req)
        .await?;
    let mut header_map = build_upload_headers(&info, is_tus_hdr);
    if let Ok(loc) = HeaderValue::from_str(&format!("/api/uploads/{}", info.session_id)) {
        header_map.insert(LOCATION, loc);
    }
    let resp_dto: UploadSessionResponseDto = info.into();
    Ok((StatusCode::CREATED, header_map, Json(resp_dto)).into_response())
}

async fn ensure_upload_session_scope(
    state: &AppState,
    session_id: UploadSessionId,
    principal: &immich_core::Principal,
) -> immich_core::ApiResult<()> {
    if let Some(ref link) = principal.shared_link {
        if !link.allow_upload {
            return Err(ApiError::Forbidden("shared link does not allow uploads".into()));
        }
    } else {
        require_permission(principal, Permission::AssetUpload)?;
    }

    let caller_link_id = principal.shared_link.as_ref().map(|l| l.id.into_inner());
    let row: Option<(uuid::Uuid, Option<uuid::Uuid>)> = sqlx::query_as(
        "SELECT user_id, shared_link_id FROM upload_sessions WHERE id = $1",
    )
    .bind(session_id.into_inner())
    .fetch_optional(state.db.pool())
    .await?;

    let Some((owner_id, session_link_id)) = row else {
        return Err(ApiError::NotFound(format!("upload session not found: {session_id}")));
    };
    if owner_id != principal.user_id.into_inner() || session_link_id != caller_link_id {
        return Err(ApiError::Forbidden("upload session does not belong to caller scope".into()));
    }
    Ok(())
}

#[utoipa::path(
    head,
    path = "/uploads/{id}",
    operation_id = "headUpload",
    tag = "Uploads",
    params(("id" = Uuid, Path, description = "Upload session ID")),
    responses((status = 200, description = "Upload session offset and status headers"))
)]
pub async fn head_upload(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<UploadSessionId>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    ensure_upload_session_scope(&state, id, &principal).await?;
    let is_tus_hdr = headers.get("tus-resumable").is_some();
    let info = upload_service(&state)
        .head_upload(id, principal.user_id)
        .await?;
    let header_map = build_upload_headers(&info, is_tus_hdr);
    Ok((StatusCode::OK, header_map).into_response())
}

#[utoipa::path(
    patch,
    path = "/uploads/{id}",
    operation_id = "appendUploadChunk",
    tag = "Uploads",
    params(("id" = Uuid, Path, description = "Upload session ID")),
    request_body(content = Vec<u8>, content_type = "application/offset+octet-stream"),
    responses((status = 204, description = "Chunk appended"))
)]
pub async fn append_upload_chunk(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<UploadSessionId>,
    headers: HeaderMap,
    chunk_data: Bytes,
) -> HttpResult<Response> {
    ensure_upload_session_scope(&state, id, &principal).await?;

    let is_tus_hdr = headers.get("tus-resumable").is_some();
    let expected_offset = parse_i64_header(&headers, "upload-offset")?.ok_or_else(|| {
        ApiError::BadRequest("Upload-Offset header is required on PATCH".into())
    })?;
    let repr_digest = header_str(&headers, "repr-digest");
    let expected_sha256 = parse_tus_upload_checksum(&headers)?;

    let info = upload_service(&state)
        .append_chunk(
            id,
            principal.user_id,
            expected_offset,
            chunk_data,
            expected_sha256,
            repr_digest.as_deref(),
        )
        .await?;

    let header_map = build_upload_headers(&info, is_tus_hdr);
    Ok((StatusCode::NO_CONTENT, header_map).into_response())
}

#[utoipa::path(
    post,
    path = "/uploads/{id}/complete",
    operation_id = "completeUpload",
    tag = "Uploads",
    params(("id" = Uuid, Path, description = "Upload session ID")),
    responses((status = 200, description = "Upload completed", body = CompleteUploadResponseDto))
)]
pub async fn complete_upload(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<UploadSessionId>,
) -> HttpResult<Response> {
    ensure_upload_session_scope(&state, id, &principal).await?;

    let result = upload_service(&state)
        .complete_upload(id, principal.user_id)
        .await?;

    let mut header_map = HeaderMap::new();
    if !result.repr_digest.is_empty()
        && let Ok(val) = HeaderValue::from_str(&result.repr_digest)
    {
        header_map.insert(HeaderName::from_static("repr-digest"), val);
    }

    let dto: CompleteUploadResponseDto = result.into();
    Ok((StatusCode::OK, header_map, Json(dto)).into_response())
}

#[utoipa::path(
    delete,
    path = "/uploads/{id}",
    operation_id = "abortUpload",
    tag = "Uploads",
    params(("id" = Uuid, Path, description = "Upload session ID")),
    responses((status = 204, description = "Upload session aborted"))
)]
pub async fn abort_upload(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<UploadSessionId>,
    headers: HeaderMap,
) -> HttpResult<Response> {
    ensure_upload_session_scope(&state, id, &principal).await?;
    let is_tus_hdr = headers.get("tus-resumable").is_some();
    upload_service(&state)
        .abort_upload(id, principal.user_id)
        .await?;

    let mut header_map = HeaderMap::new();
    if is_tus_hdr {
        header_map.insert(
            HeaderName::from_static("tus-resumable"),
            HeaderValue::from_static("1.0.0"),
        );
    }
    Ok((StatusCode::NO_CONTENT, header_map).into_response())
}

fn build_upload_headers(
    info: &immich_storage::UploadSessionInfo,
    include_tus: bool,
) -> HeaderMap {
    let mut map = HeaderMap::new();
    for (k, v) in info.response_headers(include_tus) {
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.to_ascii_lowercase().as_bytes()),
            HeaderValue::from_str(&v),
        ) {
            map.insert(name, val);
        }
    }
    map
}

fn header_str(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

fn parse_i64_header(headers: &HeaderMap, name: &str) -> Result<Option<i64>, ApiError> {
    let Some(raw) = header_str(headers, name) else {
        return Ok(None);
    };
    let val = raw
        .parse::<i64>()
        .map_err(|e| ApiError::BadRequest(format!("invalid {name} header '{raw}': {e}")))?;
    Ok(Some(val))
}

fn parse_tus_metadata(raw: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    for pair in raw.split(',') {
        let pair = pair.trim();
        if pair.is_empty() {
            continue;
        }
        if let Some((k, v)) = pair.split_once(' ') {
            if let Ok(decoded) = BASE64_STANDARD.decode(v.trim())
                && let Ok(text) = String::from_utf8(decoded)
            {
                out.push((k.trim().to_string(), text));
            }
        } else {
            out.push((pair.to_string(), String::new()));
        }
    }
    out
}

fn parse_tus_upload_checksum(headers: &HeaderMap) -> Result<Option<[u8; 32]>, ApiError> {
    let Some(raw) = header_str(headers, "upload-checksum") else {
        return Ok(None);
    };
    let (algo, b64) = raw
        .split_once(' ')
        .ok_or_else(|| ApiError::BadRequest("invalid Upload-Checksum syntax".into()))?;
    if !algo.trim().eq_ignore_ascii_case("sha256") {
        return Err(ApiError::BadRequest(format!(
            "unsupported Upload-Checksum algorithm: {algo}"
        )));
    }
    let decoded = BASE64_STANDARD
        .decode(b64.trim())
        .map_err(|e| ApiError::BadRequest(format!("invalid Upload-Checksum base64: {e}")))?;
    let arr: [u8; 32] = decoded
        .try_into()
        .map_err(|_| ApiError::BadRequest("Upload-Checksum sha256 must be 32 bytes".into()))?;
    Ok(Some(arr))
}
