use crate::access::trash_service;
use crate::dtos::{BulkAssetIdsDto, TrashResponseDto};
use axum::extract::State;
use axum::Json;
use immich_api_core::{AppState, AuthUser, HttpResult};
use immich_core::StorageKey;

#[utoipa::path(
    post,
    path = "/trash/empty",
    operation_id = "emptyTrash",
    tag = "Trash",
    responses((status = 200, description = "Trash emptied", body = TrashResponseDto))
)]
pub async fn empty_trash(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<TrashResponseDto>> {
    let res = trash_service(&state).empty_trash(&principal).await?;
    for path in &res.storage_keys_to_purge {
        if let Ok(key) = StorageKey::parse(path) {
            let _ = state.storage.delete(&key).await;
        }
    }
    Ok(Json(TrashResponseDto {
        count: res.deleted_count,
    }))
}

#[utoipa::path(
    post,
    path = "/trash/restore",
    operation_id = "restoreTrash",
    tag = "Trash",
    responses((status = 200, description = "All trashed assets restored", body = TrashResponseDto))
)]
pub async fn restore_trash(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<TrashResponseDto>> {
    let count = trash_service(&state).restore_all_trash(&principal).await?;
    Ok(Json(TrashResponseDto { count }))
}

#[utoipa::path(
    post,
    path = "/trash/restore/assets",
    operation_id = "restoreAssets",
    tag = "Trash",
    request_body = BulkAssetIdsDto,
    responses((status = 200, description = "Selected trashed assets restored", body = TrashResponseDto))
)]
pub async fn restore_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<BulkAssetIdsDto>,
) -> HttpResult<Json<TrashResponseDto>> {
    let count = trash_service(&state)
        .restore_assets(&principal, &body.ids)
        .await?;
    Ok(Json(TrashResponseDto { count }))
}
