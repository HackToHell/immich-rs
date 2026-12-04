use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use chrono::Duration as ChronoDuration;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, HttpResult};
use immich_core::{
    ApiError, AssetId, Permission, Principal, ResourceKind, SharedLinkType, StorageKey, VideoCodec,
    VideoStreamSessionId,
};
use immich_media::hls::{
    compute_variant_ladder, create_hls_session, generate_hls_segment, generate_media_playlist,
    get_hls_session, get_hls_variant_segments, revoke_hls_session, validate_segment_filename,
    HlsPrincipal, HlsSegmentKind, HlsVariantRecord, HlsVariantSpec,
};
use immich_media::TranscodeLimiter;
use sqlx::Row;
use std::sync::OnceLock;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

static TRANSCODE_LIMITER: OnceLock<TranscodeLimiter> = OnceLock::new();

fn limiter_for(state: &AppState) -> &'static TranscodeLimiter {
    TRANSCODE_LIMITER.get_or_init(|| {
        TranscodeLimiter::new(
            state.config.app.max_concurrent_transcodes,
            state.config.app.max_per_user_transcodes,
        )
    })
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(hls_master_playlist))
        .routes(routes!(hls_media_playlist))
        .routes(routes!(hls_segment))
        .routes(routes!(hls_revoke_session))
}

async fn check_hls_asset_access(
    state: &AppState,
    principal: &Principal,
    asset_id: AssetId,
) -> Result<(), ApiError> {
    if let Some(ref sl) = principal.shared_link {
        if !sl.allow_download {
            return Err(ApiError::Forbidden(
                "shared link does not allow streaming/download".into(),
            ));
        }
        let aid = asset_id.into_inner();
        let allowed = match sl.link_type {
            SharedLinkType::Album => {
                if let Some(album_id) = sl.album_id {
                    sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(
                            SELECT 1
                              FROM album_assets aa
                              JOIN assets a ON a.id = aa.asset_id
                             WHERE aa.album_id = $1
                               AND aa.asset_id = $2
                               AND a.status <> 'deleted'
                               AND a.visibility <> 'locked'
                         )",
                    )
                    .bind(album_id.into_inner())
                    .bind(aid)
                    .fetch_one(state.db.pool())
                    .await?
                } else {
                    false
                }
            }
            SharedLinkType::Individual => {
                sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS(
                        SELECT 1
                          FROM shared_link_assets sla
                          JOIN assets a ON a.id = sla.asset_id
                         WHERE sla.shared_link_id = $1
                           AND sla.asset_id = $2
                           AND a.status <> 'deleted'
                           AND a.visibility <> 'locked'
                     )",
                )
                .bind(sl.id.into_inner())
                .bind(aid)
                .fetch_one(state.db.pool())
                .await?
            }
            SharedLinkType::SmartAlbum => {
                if let Some(sa_id) = sl.smart_album_id {
                    sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(
                            SELECT 1
                              FROM smart_album_assets saa
                              JOIN assets a ON a.id = saa.asset_id
                             WHERE saa.smart_album_id = $1
                               AND saa.asset_id = $2
                               AND a.status <> 'deleted'
                               AND a.visibility <> 'locked'
                         )",
                    )
                    .bind(sa_id.into_inner())
                    .bind(aid)
                    .fetch_one(state.db.pool())
                    .await?
                } else {
                    false
                }
            }
            SharedLinkType::Memory => {
                if let Some(mem_id) = sl.memory_id {
                    sqlx::query_scalar::<_, bool>(
                        "SELECT EXISTS(
                            SELECT 1
                              FROM memory_assets ma
                              JOIN assets a ON a.id = ma.asset_id
                             WHERE ma.memory_id = $1
                               AND ma.asset_id = $2
                               AND a.status <> 'deleted'
                               AND a.visibility <> 'locked'
                         )",
                    )
                    .bind(mem_id.into_inner())
                    .bind(aid)
                    .fetch_one(state.db.pool())
                    .await?
                } else {
                    false
                }
            }
        };
        if !allowed {
            return Err(ApiError::Forbidden(
                "asset is not accessible via this shared link".into(),
            ));
        }
        return Ok(());
    }

    require_permission(principal, Permission::AssetView)?;
    let ok = state
        .access
        .check_access(
            principal,
            ResourceKind::Asset,
            Permission::AssetView,
            asset_id.into_inner(),
        )
        .await?;
    if !ok {
        return Err(ApiError::Forbidden("asset is not accessible".into()));
    }
    Ok(())
}

fn resolve_variant<'a>(
    variants: &'a [HlsVariantRecord],
    variant_index: &str,
) -> Result<&'a HlsVariantRecord, ApiError> {
    if let Ok(vid) = Uuid::parse_str(variant_index)
        && let Some(v) = variants.iter().find(|v| v.id == vid)
    {
        return Ok(v);
    }
    if let Ok(idx) = variant_index.parse::<usize>()
        && let Some(v) = variants.get(idx)
    {
        return Ok(v);
    }
    Err(ApiError::NotFound(format!(
        "HLS variant '{variant_index}' not found"
    )))
}

fn playlist_response(body: String) -> Response {
    let mut resp = Response::new(Body::from(body));
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/vnd.apple.mpegurl"),
    );
    hdrs.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

#[utoipa::path(
    get,
    path = "/assets/{id}/video/stream/main.m3u8",
    tag = "Assets",
    params(("id" = AssetId, Path, description = "Asset ID")),
    responses((status = 200, content_type = "application/vnd.apple.mpegurl", body = String))
)]
pub async fn hls_master_playlist(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<AssetId>,
) -> HttpResult<Response> {
    check_hls_asset_access(&state, &principal, id).await?;

    let row = sqlx::query(
        "SELECT width, height, duration_ms FROM assets WHERE id = $1 AND status <> 'deleted'",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound(format!("asset {id} not found")))?;

    let width = row.get::<Option<i32>, _>("width").unwrap_or(1920).max(1) as u32;
    let height = row.get::<Option<i32>, _>("height").unwrap_or(1080).max(1) as u32;
    let duration_ms = row.get::<Option<i32>, _>("duration_ms").unwrap_or(4000).max(1000);

    let cfg = state.config.system().await;
    let variants = compute_variant_ladder(width, height, cfg.ffmpeg.target_video_codec);

    let seg_len_us = 4_000_000i32;
    let total_us = duration_ms.saturating_mul(1000);
    let mut seg_durations = Vec::new();
    let mut remaining = total_us;
    while remaining > 0 {
        let d = remaining.min(seg_len_us);
        seg_durations.push(d);
        remaining -= d;
        if seg_durations.len() >= 1000 {
            break;
        }
    }
    if seg_durations.is_empty() {
        seg_durations.push(seg_len_us);
    }

    let session = create_hls_session(
        &state.db,
        id,
        HlsPrincipal::from(&principal),
        ChronoDuration::hours(4),
        &variants,
        &seg_durations,
        state.now(),
    )
    .await?;

    let mut out = String::from("#EXTM3U\n#EXT-X-VERSION:7\n#EXT-X-INDEPENDENT-SEGMENTS\n");
    for (idx, v) in session.variants.iter().enumerate() {
        let h = v.height.unwrap_or(v.resolution as u32);
        let w = v.width.unwrap_or_else(|| ((h * 16) / 9) & !1);
        let codecs = match v.codec.as_str() {
            "hevc" => "hvc1.1.6.L120.B0,mp4a.40.2",
            "av1" => "av01.0.08M.08,mp4a.40.2",
            _ => "avc1.640028,mp4a.40.2",
        };
        out.push_str(&format!(
            "#EXT-X-STREAM-INF:BANDWIDTH={},RESOLUTION={}x{},CODECS=\"{}\"\n",
            v.bitrate, w, h, codecs
        ));
        out.push_str(&format!("{}/{idx}/playlist.m3u8\n", session.id));
    }

    Ok(playlist_response(out))
}

#[utoipa::path(
    get,
    path = "/assets/{id}/video/stream/{sessionId}/{variantIndex}/playlist.m3u8",
    tag = "Assets",
    params(
        ("id" = AssetId, Path, description = "Asset ID"),
        ("sessionId" = VideoStreamSessionId, Path, description = "HLS session ID"),
        ("variantIndex" = String, Path, description = "Variant index or UUID")
    ),
    responses((status = 200, content_type = "application/vnd.apple.mpegurl", body = String))
)]
pub async fn hls_media_playlist(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path((id, session_id, variant_index)): Path<(AssetId, VideoStreamSessionId, String)>,
) -> HttpResult<Response> {
    check_hls_asset_access(&state, &principal, id).await?;
    let session = get_hls_session(
        &state.db,
        session_id,
        HlsPrincipal::from(&principal),
        state.now(),
    )
    .await?;
    if session.asset_id != id {
        return Err(ApiError::Forbidden("HLS session does not match asset".into()).into());
    }
    let variant = resolve_variant(&session.variants, &variant_index)?;
    let segments = get_hls_variant_segments(&state.db, variant.id).await?;
    let playlist = generate_media_playlist(&segments);
    Ok(playlist_response(playlist))
}

struct TempMediaGuard(std::path::PathBuf);
impl Drop for TempMediaGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

#[utoipa::path(
    get,
    path = "/assets/{id}/video/stream/{sessionId}/{variantIndex}/{filename}",
    tag = "Assets",
    params(
        ("id" = AssetId, Path, description = "Asset ID"),
        ("sessionId" = VideoStreamSessionId, Path, description = "HLS session ID"),
        ("variantIndex" = String, Path, description = "Variant index or UUID"),
        ("filename" = String, Path, description = "Segment filename (init.mp4 or seg_<n>.m4s)")
    ),
    responses((status = 200, content_type = "video/iso.segment", body = Vec<u8>))
)]
pub async fn hls_segment(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path((id, session_id, variant_index, filename)): Path<(
        AssetId,
        VideoStreamSessionId,
        String,
        String,
    )>,
) -> HttpResult<Response> {
    // Strictly validate segment filename FIRST (rejects path traversal / .ts / arbitrary files with 400).
    let seg_kind = validate_segment_filename(&filename)?;

    check_hls_asset_access(&state, &principal, id).await?;
    let session = get_hls_session(
        &state.db,
        session_id,
        HlsPrincipal::from(&principal),
        state.now(),
    )
    .await?;
    if session.asset_id != id {
        return Err(ApiError::Forbidden("HLS session does not match asset".into()).into());
    }
    let variant = resolve_variant(&session.variants, &variant_index)?;
    let segments = get_hls_variant_segments(&state.db, variant.id).await?;

    let (start_secs, dur_secs) = match seg_kind {
        HlsSegmentKind::Init => (0.0, 0.5),
        HlsSegmentKind::Media(idx) => {
            let target = segments
                .iter()
                .find(|s| s.segment_index == idx as i32)
                .ok_or_else(|| {
                    ApiError::NotFound(format!("HLS segment {filename} not found in playlist"))
                })?;
            let start_us: i64 = segments
                .iter()
                .filter(|s| s.segment_index < idx as i32)
                .map(|s| s.duration_us as i64)
                .sum();
            (
                (start_us as f64) / 1_000_000.0,
                (target.duration_us as f64) / 1_000_000.0,
            )
        }
    };

    let original_path: String = sqlx::query_scalar(
        "SELECT original_path FROM assets WHERE id = $1 AND status <> 'deleted'",
    )
    .bind(id.into_inner())
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound(format!("asset {id} not found")))?;

    let local_candidate = state.config.app.media_location.join(&original_path);
    let mut _temp_guard: Option<TempMediaGuard> = None;
    let input_path = if local_candidate.is_file() {
        local_candidate
    } else {
        let key = StorageKey::parse(&original_path)?;
        let bytes = state.storage.get_bytes(&key).await?;
        let tmp_file =
            std::env::temp_dir().join(format!("immich_hls_src_{}.mp4", Uuid::now_v7().simple()));
        tokio::fs::write(&tmp_file, &bytes)
            .await
            .map_err(|e| ApiError::Internal(format!("stage HLS source failed: {e}")))?;
        _temp_guard = Some(TempMediaGuard(tmp_file.clone()));
        tmp_file
    };

    let codec = match variant.codec.as_str() {
        "hevc" => VideoCodec::Hevc,
        "av1" => VideoCodec::Av1,
        _ => VideoCodec::H264,
    };
    let h = variant.resolution as u32;
    let w = variant.width.unwrap_or_else(|| ((h * 16) / 9) & !1);
    let spec = HlsVariantSpec {
        resolution: variant.resolution,
        width: w,
        height: h,
        bitrate: variant.bitrate,
        codec,
    };
    let cfg = state.config.system().await;
    let data = generate_hls_segment(
        &input_path,
        principal.user_id,
        &spec,
        &filename,
        start_secs,
        dur_secs,
        cfg.ffmpeg.accel,
        limiter_for(&state),
        &state.config.app.timeouts,
    )
    .await?;

    let mut resp = Response::new(Body::from(data));
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("video/iso.segment"),
    );
    hdrs.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    Ok(resp)
}

#[utoipa::path(
    delete,
    path = "/assets/{id}/video/stream/{sessionId}",
    tag = "Assets",
    params(
        ("id" = AssetId, Path, description = "Asset ID"),
        ("sessionId" = VideoStreamSessionId, Path, description = "HLS session ID")
    ),
    responses((status = 204))
)]
pub async fn hls_revoke_session(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path((id, session_id)): Path<(AssetId, VideoStreamSessionId)>,
) -> HttpResult<StatusCode> {
    check_hls_asset_access(&state, &principal, id).await?;
    revoke_hls_session(&state.db, session_id, HlsPrincipal::from(&principal)).await?;
    Ok(StatusCode::NO_CONTENT)
}
