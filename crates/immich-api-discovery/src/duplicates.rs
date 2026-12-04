use crate::common::{fetch_assets_dtos_ordered, BulkIdsDto};
use axum::extract::{Path, State};
use axum::Json;
use http::StatusCode;
use immich_ai::{DuplicateDetectionService, DuplicateResolutionAction};
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::dtos::AssetResponseDto;
use immich_core::{AssetId, Permission};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DuplicateResponseDto {
    pub duplicate_id: Uuid,
    pub assets: Vec<AssetResponseDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum DuplicateResolutionActionDto {
    Trash,
    Delete,
    #[serde(alias = "keep_all", alias = "keepAll")]
    KeepAll,
}

impl From<DuplicateResolutionActionDto> for DuplicateResolutionAction {
    fn from(v: DuplicateResolutionActionDto) -> Self {
        match v {
            DuplicateResolutionActionDto::Trash => Self::Trash,
            DuplicateResolutionActionDto::Delete => Self::Delete,
            DuplicateResolutionActionDto::KeepAll => Self::KeepAll,
        }
    }
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolveDuplicatesRequest {
    pub duplicate_id: Uuid,
    pub keep_asset_id: AssetId,
    pub action: DuplicateResolutionActionDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ResolveDuplicatesResponseDto {
    pub affected: u64,
}

#[utoipa::path(
    get,
    path = "/duplicates",
    tag = "Duplicates",
    responses(
        (status = 200, description = "List duplicate asset clusters", body = Vec<DuplicateResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_duplicates(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<DuplicateResponseDto>>> {
    require_permission(&principal, Permission::DuplicateRead)?;
    let groups = DuplicateDetectionService::new(state.db.clone())
        .list_duplicates(principal.user_id)
        .await?;

    let all_ids: Vec<Uuid> = groups
        .iter()
        .flat_map(|g| g.assets.iter().map(|a| a.asset_id.into_inner()))
        .collect();
    let hydrated = fetch_assets_dtos_ordered(state.db.pool(), &all_ids, principal.show_exif()).await?;
    let by_id: HashMap<Uuid, AssetResponseDto> = hydrated
        .into_iter()
        .map(|a| (a.id.into_inner(), a))
        .collect();

    let mut out = Vec::with_capacity(groups.len());
    for g in groups {
        let assets: Vec<AssetResponseDto> = g
            .assets
            .iter()
            .filter_map(|summary| by_id.get(&summary.asset_id.into_inner()).cloned())
            .collect();
        if assets.len() >= 2 {
            out.push(DuplicateResponseDto {
                duplicate_id: g.duplicate_id,
                assets,
            });
        }
    }

    Ok(Json(out))
}

#[utoipa::path(
    delete,
    path = "/duplicates",
    tag = "Duplicates",
    request_body = BulkIdsDto,
    responses(
        (status = 204, description = "Dismiss duplicate clusters"),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn delete_duplicates(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Json(req): Json<BulkIdsDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::DuplicateDelete)?;
    let svc = DuplicateDetectionService::new(state.db.clone());
    for dup_id in req.ids {
        svc.dismiss_duplicate(principal.user_id, dup_id).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/duplicates/{id}",
    tag = "Duplicates",
    params(("id" = Uuid, Path, description = "Duplicate group ID")),
    responses(
        (status = 204, description = "Dismiss a duplicate cluster"),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn delete_duplicate(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::DuplicateDelete)?;
    DuplicateDetectionService::new(state.db.clone())
        .dismiss_duplicate(principal.user_id, id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/duplicates/resolve",
    tag = "Duplicates",
    request_body = ResolveDuplicatesRequest,
    responses(
        (status = 200, description = "Resolve duplicate cluster", body = ResolveDuplicatesResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn resolve_duplicates(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Json(req): Json<ResolveDuplicatesRequest>,
) -> HttpResult<Json<ResolveDuplicatesResponseDto>> {
    require_permission(&principal, Permission::DuplicateDelete)?;
    if matches!(
        req.action,
        DuplicateResolutionActionDto::Trash | DuplicateResolutionActionDto::Delete
    ) {
        require_permission(&principal, Permission::AssetDelete)?;
    }

    let affected = DuplicateDetectionService::new(state.db.clone())
        .resolve_duplicates(
            principal.user_id,
            req.duplicate_id,
            req.keep_asset_id,
            req.action.into(),
        )
        .await?;

    Ok(Json(ResolveDuplicatesResponseDto { affected }))
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_duplicates))
        .routes(routes!(delete_duplicates))
        .routes(routes!(delete_duplicate))
        .routes(routes!(resolve_duplicates))
}
