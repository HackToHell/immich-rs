use crate::dtos::{SyncAckDeleteRequestDto, SyncAckSetRequestDto, SyncStreamRequestDto};
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{header, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{ApiError, Permission, SyncAckDto};
use immich_sync::SyncService;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(sync_stream))
        .routes(routes!(get_sync_acks, set_sync_acks, delete_sync_acks))
}

#[utoipa::path(
    post,
    path = "/sync/stream",
    tag = "Sync",
    request_body = SyncStreamRequestDto,
    responses((status = 200, content_type = "application/jsonlines+json", body = String))
)]
pub async fn sync_stream(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<SyncStreamRequestDto>,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::SyncStream)?;
    let sync = SyncService::with_clock(state.db.clone(), state.clock.clone());
    let events = sync
        .stream_sync_events_with_reset(
            &principal,
            &body.types,
            body.limit.unwrap_or(10_000),
            body.reset.unwrap_or(false),
        )
        .await?;
    let ndjson = SyncService::serialize_ndjson(&events)?;

    let mut resp = Response::new(Body::from(ndjson));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/jsonlines+json"),
    );
    Ok(resp)
}

#[utoipa::path(
    get,
    path = "/sync/ack",
    tag = "Sync",
    responses((status = 200, body = Vec<SyncAckDto>))
)]
pub async fn get_sync_acks(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<SyncAckDto>>> {
    require_permission(&principal, Permission::SyncCheckpointRead)?;
    let session = principal.session.as_ref().ok_or_else(|| {
        ApiError::Forbidden("Sync endpoints require an authenticated session".into())
    })?;
    let sync = SyncService::with_clock(state.db.clone(), state.clock.clone());
    let acks = sync.get_acks(session.id).await?;
    Ok(Json(acks))
}

#[utoipa::path(
    post,
    path = "/sync/ack",
    tag = "Sync",
    request_body = SyncAckSetRequestDto,
    responses((status = 204))
)]
pub async fn set_sync_acks(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<SyncAckSetRequestDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SyncCheckpointUpdate)?;
    let session = principal.session.as_ref().ok_or_else(|| {
        ApiError::Forbidden("Sync endpoints require an authenticated session".into())
    })?;
    let sync = SyncService::with_clock(state.db.clone(), state.clock.clone());
    sync.set_acks(session.id, &body.acks).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/sync/ack",
    tag = "Sync",
    request_body(content = Option<SyncAckDeleteRequestDto>, description = "Optional entity types to delete"),
    responses((status = 204))
)]
pub async fn delete_sync_acks(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    body: Bytes,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SyncCheckpointDelete)?;
    let session = principal.session.as_ref().ok_or_else(|| {
        ApiError::Forbidden("Sync endpoints require an authenticated session".into())
    })?;
    let parsed: SyncAckDeleteRequestDto = if body.is_empty() {
        SyncAckDeleteRequestDto::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid sync ack delete body: {e}")))?
    };
    let sync = SyncService::with_clock(state.db.clone(), state.clock.clone());
    sync.delete_acks(session.id, parsed.types.as_deref()).await?;
    Ok(StatusCode::NO_CONTENT)
}
