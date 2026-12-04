use axum::extract::{Path, Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use http::StatusCode;
use immich_ai::{
    AiModelDto, AiModelRegistryService, DistanceMetric, EmbeddingSpaceDto, EmbeddingTask,
    UpsertAiModelRequest,
};
use immich_api_core::{require_permission, AdminUser, AppState, AuthUser, HttpResult};
use immich_core::{AiModelId, ApiError, EmbeddingSpaceId, Permission};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum EmbeddingTaskDto {
    Clip,
    Face,
    Caption,
    Audio,
}

impl From<EmbeddingTaskDto> for EmbeddingTask {
    fn from(t: EmbeddingTaskDto) -> Self {
        match t {
            EmbeddingTaskDto::Clip => Self::Clip,
            EmbeddingTaskDto::Face => Self::Face,
            EmbeddingTaskDto::Caption => Self::Caption,
            EmbeddingTaskDto::Audio => Self::Audio,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum DistanceMetricDto {
    #[default]
    Cosine,
    L2,
    Ip,
}

impl From<DistanceMetricDto> for DistanceMetric {
    fn from(m: DistanceMetricDto) -> Self {
        match m {
            DistanceMetricDto::Cosine => Self::Cosine,
            DistanceMetricDto::L2 => Self::L2,
            DistanceMetricDto::Ip => Self::Ip,
        }
    }
}

#[derive(Debug, Clone, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListAiTaskParams {
    pub task: Option<String>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateEmbeddingSpaceRequest {
    pub name: String,
    pub task: EmbeddingTaskDto,
    pub dimensions: i32,
    #[serde(default)]
    pub distance_metric: DistanceMetricDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingSpaceApiDto {
    pub id: EmbeddingSpaceId,
    pub name: String,
    pub task: String,
    pub dimensions: i32,
    pub distance_metric: String,
    pub is_active: bool,
    pub created_at: DateTime<Utc>,
}

impl From<EmbeddingSpaceDto> for EmbeddingSpaceApiDto {
    fn from(s: EmbeddingSpaceDto) -> Self {
        Self {
            id: s.id,
            name: s.name,
            task: s.task,
            dimensions: s.dimensions,
            distance_metric: s.distance_metric,
            is_active: s.is_active,
            created_at: s.created_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AiModelApiDto {
    pub id: AiModelId,
    pub embedding_space_id: Option<EmbeddingSpaceId>,
    pub task: String,
    pub model_name: String,
    pub model_version: String,
    pub provider: String,
    pub is_active: bool,
    pub config: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

impl From<AiModelDto> for AiModelApiDto {
    fn from(m: AiModelDto) -> Self {
        Self {
            id: m.id,
            embedding_space_id: m.embedding_space_id,
            task: m.task,
            model_name: m.model_name,
            model_version: m.model_version,
            provider: m.provider,
            is_active: m.is_active,
            config: m.config,
            created_at: m.created_at,
        }
    }
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpsertAiModelApiRequest {
    pub embedding_space_id: Option<EmbeddingSpaceId>,
    pub task: String,
    pub model_name: String,
    #[serde(default = "default_version")]
    pub model_version: String,
    #[serde(default = "default_provider")]
    pub provider: String,
    #[serde(default = "default_true")]
    pub is_active: bool,
    #[serde(default = "default_json_obj")]
    pub config: serde_json::Value,
}

fn default_version() -> String {
    "v1".to_string()
}

fn default_provider() -> String {
    "immich-ml".to_string()
}

fn default_true() -> bool {
    true
}

fn default_json_obj() -> serde_json::Value {
    serde_json::json!({})
}

impl From<UpsertAiModelApiRequest> for UpsertAiModelRequest {
    fn from(r: UpsertAiModelApiRequest) -> Self {
        Self {
            embedding_space_id: r.embedding_space_id,
            task: r.task,
            model_name: r.model_name,
            model_version: r.model_version,
            provider: r.provider,
            is_active: r.is_active,
            config: r.config,
        }
    }
}

#[utoipa::path(
    get,
    path = "/ai/spaces",
    tag = "AI Registry",
    params(ListAiTaskParams),
    responses(
        (status = 200, description = "List embedding spaces", body = Vec<EmbeddingSpaceApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn list_ai_spaces(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<ListAiTaskParams>,
) -> HttpResult<Json<Vec<EmbeddingSpaceApiDto>>> {
    require_permission(&principal, Permission::AiModelRead)?;
    let task = match params.task.as_deref() {
        Some(raw) => Some(EmbeddingTask::from_str_opt(raw).ok_or_else(|| {
            ApiError::BadRequest(format!("invalid embedding task: '{raw}'"))
        })?),
        None => None,
    };
    let spaces = AiModelRegistryService::new(state.db.clone())
        .list_embedding_spaces(task)
        .await?;
    Ok(Json(spaces.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/ai/spaces",
    tag = "AI Registry",
    request_body = CreateEmbeddingSpaceRequest,
    responses(
        (status = 201, description = "Create embedding space with LIST partition and HNSW index", body = EmbeddingSpaceApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn create_ai_space(
    AdminUser(principal): AdminUser,
    State(state): State<AppState>,
    Json(req): Json<CreateEmbeddingSpaceRequest>,
) -> HttpResult<(StatusCode, Json<EmbeddingSpaceApiDto>)> {
    require_permission(&principal, Permission::AiModelAdmin)?;
    let space = AiModelRegistryService::new(state.db.clone())
        .create_embedding_space(
            &req.name,
            req.task.into(),
            req.dimensions,
            req.distance_metric.into(),
        )
        .await?;
    Ok((StatusCode::CREATED, Json(space.into())))
}

#[utoipa::path(
    post,
    path = "/ai/spaces/{id}/activate",
    tag = "AI Registry",
    params(("id" = Uuid, Path, description = "Embedding space ID")),
    responses(
        (status = 200, description = "Atomically activate embedding space for its task", body = EmbeddingSpaceApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn activate_ai_space(
    AdminUser(principal): AdminUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<EmbeddingSpaceApiDto>> {
    require_permission(&principal, Permission::AiModelAdmin)?;
    let space = AiModelRegistryService::new(state.db.clone())
        .activate_embedding_space(EmbeddingSpaceId::from_uuid(id))
        .await?;
    Ok(Json(space.into()))
}

#[utoipa::path(
    get,
    path = "/ai/models",
    tag = "AI Registry",
    params(ListAiTaskParams),
    responses(
        (status = 200, description = "List registered AI models", body = Vec<AiModelApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn list_ai_models(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<ListAiTaskParams>,
) -> HttpResult<Json<Vec<AiModelApiDto>>> {
    require_permission(&principal, Permission::AiModelRead)?;
    let models = AiModelRegistryService::new(state.db.clone())
        .list_ai_models(params.task.as_deref())
        .await?;
    Ok(Json(models.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    put,
    path = "/ai/models",
    tag = "AI Registry",
    request_body = UpsertAiModelApiRequest,
    responses(
        (status = 200, description = "Register or update AI model", body = AiModelApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn upsert_ai_model(
    AdminUser(principal): AdminUser,
    State(state): State<AppState>,
    Json(req): Json<UpsertAiModelApiRequest>,
) -> HttpResult<Json<AiModelApiDto>> {
    require_permission(&principal, Permission::AiModelAdmin)?;
    let model = AiModelRegistryService::new(state.db.clone())
        .upsert_ai_model(req.into())
        .await?;
    Ok(Json(model.into()))
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_ai_spaces))
        .routes(routes!(create_ai_space))
        .routes(routes!(activate_ai_space))
        .routes(routes!(list_ai_models))
        .routes(routes!(upsert_ai_model))
}
