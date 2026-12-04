use crate::dto::deserialize_double_option;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{
    AccessEvaluator, ApiError, AssetResponseDto, EmbeddingSpaceId, EvaluationMode, Permission,
    ResourceKind, SearchOrder, SmartAlbumId, SmartAlbumResponseDto,
};
use immich_sharing::{
    CreateSmartAlbumRequest, SmartAlbumService, UnifiedAccessEvaluator, UpdateSmartAlbumRequest,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSmartAlbumBody {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub filter_ast: serde_json::Value,
    pub semantic_query: Option<String>,
    pub semantic_space_id: Option<EmbeddingSpaceId>,
    pub semantic_embedding: Option<Vec<f32>>,
    pub semantic_threshold: Option<f32>,
    pub order: Option<SearchOrder>,
    pub max_assets: Option<i32>,
    pub evaluation_mode: Option<EvaluationMode>,
    pub include_partner_assets: Option<bool>,
    pub is_activity_enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSmartAlbumBody {
    pub name: Option<String>,
    pub description: Option<String>,
    pub filter_ast: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub semantic_query: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<EmbeddingSpaceId>, nullable = true)]
    pub semantic_space_id: Option<Option<EmbeddingSpaceId>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<Vec<f32>>, nullable = true)]
    pub semantic_embedding: Option<Option<Vec<f32>>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<f32>, nullable = true)]
    pub semantic_threshold: Option<Option<f32>>,
    pub order: Option<SearchOrder>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<i32>, nullable = true)]
    pub max_assets: Option<Option<i32>>,
    pub evaluation_mode: Option<EvaluationMode>,
    pub include_partner_assets: Option<bool>,
    pub is_activity_enabled: Option<bool>,
}

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct SmartAlbumAssetsQuery {
    pub limit: Option<i64>,
    pub offset: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaterializeSmartAlbumResponse {
    pub id: SmartAlbumId,
    pub asset_count: usize,
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_smart_albums, create_smart_album))
        .routes(routes!(
            get_smart_album,
            update_smart_album,
            delete_smart_album
        ))
        .routes(routes!(get_smart_album_assets))
        .routes(routes!(materialize_smart_album))
}

#[utoipa::path(
    get,
    path = "/smart-albums",
    tag = "Smart Albums",
    responses((status = 200, description = "List smart albums (v2027)", body = [SmartAlbumResponseDto]))
)]
pub async fn list_smart_albums(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<SmartAlbumResponseDto>>> {
    require_permission(&principal, Permission::SmartAlbumRead)?;
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let list = svc.list(&principal).await?;
    Ok(Json(list))
}

#[utoipa::path(
    post,
    path = "/smart-albums",
    tag = "Smart Albums",
    request_body = CreateSmartAlbumBody,
    responses((status = 201, description = "Create smart album (v2027)", body = SmartAlbumResponseDto))
)]
pub async fn create_smart_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<CreateSmartAlbumBody>,
) -> HttpResult<(StatusCode, Json<SmartAlbumResponseDto>)> {
    require_permission(&principal, Permission::SmartAlbumCreate)?;
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let req = CreateSmartAlbumRequest {
        name: body.name,
        description: body.description,
        filter_ast: body.filter_ast,
        semantic_query: body.semantic_query,
        semantic_space_id: body.semantic_space_id,
        semantic_embedding: body.semantic_embedding,
        semantic_threshold: body.semantic_threshold,
        order: body.order,
        max_assets: body.max_assets,
        evaluation_mode: body.evaluation_mode,
        include_partner_assets: body.include_partner_assets,
        is_activity_enabled: body.is_activity_enabled,
    };
    let created = svc.create(&principal, req).await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[utoipa::path(
    get,
    path = "/smart-albums/{id}",
    tag = "Smart Albums",
    params(("id" = SmartAlbumId, Path, description = "Smart Album ID")),
    responses((status = 200, description = "Get smart album (v2027)", body = SmartAlbumResponseDto))
)]
pub async fn get_smart_album(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<SmartAlbumId>,
) -> HttpResult<Json<SmartAlbumResponseDto>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::SmartAlbumRead)?;
    }
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let dto = svc.get(&principal, id).await?;
    Ok(Json(dto))
}

#[utoipa::path(
    patch,
    path = "/smart-albums/{id}",
    tag = "Smart Albums",
    params(("id" = SmartAlbumId, Path, description = "Smart Album ID")),
    request_body = UpdateSmartAlbumBody,
    responses((status = 200, description = "Update smart album (v2027)", body = SmartAlbumResponseDto))
)]
pub async fn update_smart_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SmartAlbumId>,
    Json(body): Json<UpdateSmartAlbumBody>,
) -> HttpResult<Json<SmartAlbumResponseDto>> {
    require_permission(&principal, Permission::SmartAlbumUpdate)?;
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let req = UpdateSmartAlbumRequest {
        name: body.name,
        description: body.description,
        filter_ast: body.filter_ast,
        semantic_query: body.semantic_query,
        semantic_space_id: body.semantic_space_id,
        semantic_embedding: body.semantic_embedding,
        semantic_threshold: body.semantic_threshold,
        order: body.order,
        max_assets: body.max_assets,
        evaluation_mode: body.evaluation_mode,
        include_partner_assets: body.include_partner_assets,
        is_activity_enabled: body.is_activity_enabled,
    };
    let updated = svc.update(&principal, id, req).await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/smart-albums/{id}",
    tag = "Smart Albums",
    params(("id" = SmartAlbumId, Path, description = "Smart Album ID")),
    responses((status = 204, description = "Delete smart album (v2027)"))
)]
pub async fn delete_smart_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SmartAlbumId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SmartAlbumDelete)?;
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/smart-albums/{id}/assets",
    tag = "Smart Albums",
    params(
        ("id" = SmartAlbumId, Path, description = "Smart Album ID"),
        SmartAlbumAssetsQuery
    ),
    responses((status = 200, description = "Get smart album assets (v2027)", body = [AssetResponseDto]))
)]
pub async fn get_smart_album_assets(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Path(id): Path<SmartAlbumId>,
    Query(query): Query<SmartAlbumAssetsQuery>,
) -> HttpResult<Json<Vec<AssetResponseDto>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::SmartAlbumRead)?;
    }
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let assets = svc
        .get_assets(
            &principal,
            id,
            query.limit.unwrap_or(250),
            query.offset.unwrap_or(0),
        )
        .await?;
    Ok(Json(assets))
}

#[utoipa::path(
    post,
    path = "/smart-albums/{id}/materialize",
    tag = "Smart Albums",
    params(("id" = SmartAlbumId, Path, description = "Smart Album ID")),
    responses((status = 200, description = "Materialize smart album (v2027)", body = MaterializeSmartAlbumResponse))
)]
pub async fn materialize_smart_album(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<SmartAlbumId>,
) -> HttpResult<Json<MaterializeSmartAlbumResponse>> {
    require_permission(&principal, Permission::SmartAlbumUpdate)?;
    let access = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    let allowed = access
        .check_access(
            &principal,
            ResourceKind::SmartAlbum,
            Permission::SmartAlbumUpdate,
            id.into_inner(),
        )
        .await?;
    if !allowed {
        return Err(ApiError::Forbidden("no write access to smart album".into()).into());
    }
    let svc = SmartAlbumService::with_clock(state.db.clone(), state.clock.clone());
    let asset_count = svc.materialize_smart_album(id).await?;
    Ok(Json(MaterializeSmartAlbumResponse { id, asset_count }))
}
