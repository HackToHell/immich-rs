use crate::dto::{deserialize_double_option, BulkAssetIdStatusDto, BulkIdsBody};
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{AssetId, Permission, TagId, TagResponseDto};
use immich_sharing::{CreateTagRequest, TagService, UpdateTagRequest};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use utoipa::ToSchema;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateTagBody {
    pub name: String,
    pub color: Option<String>,
    pub parent_id: Option<TagId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpsertTagsBody {
    pub tags: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateTagBody {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub color: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<TagId>, nullable = true)]
    pub parent_id: Option<Option<TagId>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkTagAssetsBody {
    pub tag_ids: Vec<TagId>,
    pub asset_ids: Vec<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct BulkTagAssetItemDto {
    pub tag_id: TagId,
    pub asset_id: AssetId,
    pub success: bool,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_tags, create_tag, upsert_tags))
        .routes(routes!(tag_assets_bulk))
        .routes(routes!(get_tag, update_tag, delete_tag))
        .routes(routes!(tag_assets, untag_assets))
}

#[utoipa::path(
    get,
    path = "/tags",
    tag = "Tags",
    responses((status = 200, description = "List tags", body = [TagResponseDto]))
)]
pub async fn list_tags(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<TagResponseDto>>> {
    require_permission(&principal, Permission::TagRead)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let tags = svc.list_tags(&principal).await?;
    Ok(Json(tags))
}

#[utoipa::path(
    post,
    path = "/tags",
    tag = "Tags",
    request_body = CreateTagBody,
    responses((status = 201, description = "Create hierarchical tag", body = TagResponseDto))
)]
pub async fn create_tag(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateTagBody>,
) -> HttpResult<(StatusCode, Json<TagResponseDto>)> {
    require_permission(&principal, Permission::TagCreate)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateTagRequest {
        name: body.name,
        color: body.color,
        parent_id: body.parent_id,
    };
    let created = svc.create_tag(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[utoipa::path(
    put,
    path = "/tags",
    tag = "Tags",
    request_body = UpsertTagsBody,
    responses((status = 200, description = "Bulk upsert hierarchical tags", body = [TagResponseDto]))
)]
pub async fn upsert_tags(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<UpsertTagsBody>,
) -> HttpResult<Json<Vec<TagResponseDto>>> {
    require_permission(&principal, Permission::TagCreate)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let tags = svc.bulk_upsert(&principal, &body.tags).await?;
    Ok(Json(tags))
}

#[utoipa::path(
    put,
    path = "/tags/assets",
    tag = "Tags",
    request_body = BulkTagAssetsBody,
    responses((status = 200, description = "Tag multiple assets across multiple tags", body = [BulkTagAssetItemDto]))
)]
pub async fn tag_assets_bulk(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<BulkTagAssetsBody>,
) -> HttpResult<Json<Vec<BulkTagAssetItemDto>>> {
    require_permission(&principal, Permission::TagAsset)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let mut results = Vec::new();
    for tag_id in body.tag_ids {
        let added: HashSet<AssetId> = svc
            .tag_assets(&principal, tag_id, &body.asset_ids)
            .await?
            .into_iter()
            .collect();
        for &asset_id in &body.asset_ids {
            results.push(BulkTagAssetItemDto {
                tag_id,
                asset_id,
                success: added.contains(&asset_id),
            });
        }
    }
    Ok(Json(results))
}

#[utoipa::path(
    get,
    path = "/tags/{id}",
    tag = "Tags",
    params(("id" = TagId, Path, description = "Tag ID")),
    responses((status = 200, description = "Get tag", body = TagResponseDto))
)]
pub async fn get_tag(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<TagId>,
) -> HttpResult<Json<TagResponseDto>> {
    require_permission(&principal, Permission::TagRead)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let tag = svc.get_tag(&principal, id).await?;
    Ok(Json(tag))
}

#[utoipa::path(
    put,
    path = "/tags/{id}",
    tag = "Tags",
    params(("id" = TagId, Path, description = "Tag ID")),
    request_body = UpdateTagBody,
    responses((status = 200, description = "Update tag", body = TagResponseDto))
)]
pub async fn update_tag(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<TagId>,
    Json(body): Json<UpdateTagBody>,
) -> HttpResult<Json<TagResponseDto>> {
    require_permission(&principal, Permission::TagUpdate)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let req = UpdateTagRequest {
        name: body.name,
        color: body.color,
        parent_id: body.parent_id,
    };
    let updated = svc.update_tag(&principal, id, req).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/tags/{id}",
    tag = "Tags",
    params(("id" = TagId, Path, description = "Tag ID")),
    responses((status = 204, description = "Delete tag"))
)]
pub async fn delete_tag(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<TagId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::TagDelete)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete_tag(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/tags/{id}/assets",
    tag = "Tags",
    params(("id" = TagId, Path, description = "Tag ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Tag assets", body = [BulkAssetIdStatusDto]))
)]
pub async fn tag_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<TagId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<BulkAssetIdStatusDto>>> {
    require_permission(&principal, Permission::TagAsset)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let tagged: HashSet<AssetId> = svc
        .tag_assets(&principal, id, &body.ids)
        .await?
        .into_iter()
        .collect();
    Ok(Json(
        body.ids
            .into_iter()
            .map(|asset_id| {
                let ok = tagged.contains(&asset_id);
                BulkAssetIdStatusDto {
                    id: asset_id,
                    success: ok,
                    error: if ok { None } else { Some("not_found".into()) },
                }
            })
            .collect(),
    ))
}

#[utoipa::path(
    delete,
    path = "/tags/{id}/assets",
    tag = "Tags",
    params(("id" = TagId, Path, description = "Tag ID")),
    request_body = BulkIdsBody,
    responses((status = 200, description = "Untag assets", body = [BulkAssetIdStatusDto]))
)]
pub async fn untag_assets(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<TagId>,
    Json(body): Json<BulkIdsBody>,
) -> HttpResult<Json<Vec<BulkAssetIdStatusDto>>> {
    require_permission(&principal, Permission::TagAsset)?;
    let svc = TagService::with_clock(state.db.clone(), state.clock.clone());
    let untagged: HashSet<AssetId> = svc
        .untag_assets(&principal, id, &body.ids)
        .await?
        .into_iter()
        .collect();
    Ok(Json(
        body.ids
            .into_iter()
            .map(|asset_id| {
                let ok = untagged.contains(&asset_id);
                BulkAssetIdStatusDto {
                    id: asset_id,
                    success: ok,
                    error: if ok { None } else { Some("not_found".into()) },
                }
            })
            .collect(),
    ))
}
