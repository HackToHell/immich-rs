use crate::common::{fetch_assets_dtos_ordered, BulkIdResponseDto, BulkIdsDto};
use axum::extract::{Path, Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use http::StatusCode;
use immich_ai::{GeneratedMemorySummary, SmartMemoryGenerator, SmartMemoryOptions};
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::dtos::{AssetResponseDto, MemoryResponseDto};
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, AssetId, AssetOrder, EmbeddingSpaceId, LegacyMemoryType,
    MemoryId, MemoryType, Permission, ResourceKind, UserId,
};
use immich_sharing::UnifiedAccessEvaluator;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::{HashMap, HashSet};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

#[derive(Debug, Clone, Default, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct LegacyMemoriesParams {
    #[serde(rename = "for")]
    pub for_date: Option<DateTime<Utc>>,
    #[serde(rename = "type")]
    pub memory_type: Option<LegacyMemoryType>,
    pub is_saved: Option<bool>,
    pub is_trashed: Option<bool>,
    pub order: Option<AssetOrder>,
    pub size: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SmartMemoriesParams {
    #[serde(rename = "type")]
    pub memory_type: Option<MemoryType>,
    pub is_saved: Option<bool>,
    pub is_trashed: Option<bool>,
    #[serde(default)]
    pub include_legacy: bool,
    pub order: Option<AssetOrder>,
    pub size: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateMemoryRequest {
    #[serde(rename = "type")]
    pub memory_type: MemoryType,
    #[serde(default = "default_json_obj")]
    pub data: serde_json::Value,
    #[serde(default)]
    pub is_saved: bool,
    pub memory_at: DateTime<Utc>,
    pub seen_at: Option<DateTime<Utc>>,
    pub show_at: Option<DateTime<Utc>>,
    pub hide_at: Option<DateTime<Utc>>,
    #[serde(default)]
    pub asset_ids: Vec<Uuid>,
}

fn default_json_obj() -> serde_json::Value {
    serde_json::json!({})
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateMemoryRequest {
    pub is_saved: Option<bool>,
    pub memory_at: Option<DateTime<Utc>>,
    pub seen_at: Option<DateTime<Utc>>,
    pub show_at: Option<DateTime<Utc>>,
    pub hide_at: Option<DateTime<Utc>>,
    pub data: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemoryStatisticsResponseDto {
    pub total: i64,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GenerateSmartMemoriesRequest {
    pub enable_on_this_day: Option<bool>,
    pub enable_birthday: Option<bool>,
    pub enable_trips: Option<bool>,
    pub home_location: Option<(f64, f64)>,
    pub trip_min_home_distance_km: Option<f64>,
    pub trip_eps_km: Option<f64>,
    pub trip_eps_hours: Option<i64>,
    pub trip_min_assets: Option<usize>,
    pub enable_events: Option<bool>,
    pub event_eps_hours: Option<i64>,
    pub event_min_assets: Option<usize>,
    pub enable_people_together: Option<bool>,
    pub people_together_min_assets: Option<usize>,
    pub enable_year_in_review: Option<bool>,
    pub enable_season_recap: Option<bool>,
    pub recap_year: Option<i32>,
    pub recap_min_assets: Option<usize>,
    pub recap_max_assets: Option<usize>,
    pub mmr_lambda: Option<f32>,
    pub embedding_space_id: Option<EmbeddingSpaceId>,
}

impl GenerateSmartMemoriesRequest {
    fn into_options(self) -> SmartMemoryOptions {
        let mut opts = SmartMemoryOptions::default();
        if let Some(v) = self.enable_on_this_day { opts.enable_on_this_day = v; }
        if let Some(v) = self.enable_birthday { opts.enable_birthday = v; }
        if let Some(v) = self.enable_trips { opts.enable_trips = v; }
        if let Some(v) = self.home_location { opts.home_location = Some(v); }
        if let Some(v) = self.trip_min_home_distance_km { opts.trip_min_home_distance_km = v; }
        if let Some(v) = self.trip_eps_km { opts.trip_eps_km = v; }
        if let Some(v) = self.trip_eps_hours { opts.trip_eps_hours = v; }
        if let Some(v) = self.trip_min_assets { opts.trip_min_assets = v; }
        if let Some(v) = self.enable_events { opts.enable_events = v; }
        if let Some(v) = self.event_eps_hours { opts.event_eps_hours = v; }
        if let Some(v) = self.event_min_assets { opts.event_min_assets = v; }
        if let Some(v) = self.enable_people_together { opts.enable_people_together = v; }
        if let Some(v) = self.people_together_min_assets { opts.people_together_min_assets = v; }
        if let Some(v) = self.enable_year_in_review { opts.enable_year_in_review = v; }
        if let Some(v) = self.enable_season_recap { opts.enable_season_recap = v; }
        if let Some(v) = self.recap_year { opts.recap_year = Some(v); }
        if let Some(v) = self.recap_min_assets { opts.recap_min_assets = v; }
        if let Some(v) = self.recap_max_assets { opts.recap_max_assets = v; }
        if let Some(v) = self.mmr_lambda { opts.mmr_lambda = v; }
        if let Some(v) = self.embedding_space_id { opts.embedding_space_id = Some(v); }
        opts
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GeneratedMemorySummaryDto {
    pub id: MemoryId,
    pub memory_type: MemoryType,
    pub dedup_key: String,
    pub data: serde_json::Value,
    pub asset_ids: Vec<AssetId>,
}

impl From<GeneratedMemorySummary> for GeneratedMemorySummaryDto {
    fn from(m: GeneratedMemorySummary) -> Self {
        Self {
            id: m.id,
            memory_type: m.memory_type,
            dedup_key: m.dedup_key,
            data: m.data,
            asset_ids: m.asset_ids,
        }
    }
}

fn parse_memory_type(s: &str) -> MemoryType {
    match s {
        "on_this_day" => MemoryType::OnThisDay,
        "birthday" => MemoryType::Birthday,
        "trip" => MemoryType::Trip,
        "event" => MemoryType::Event,
        "people_together" => MemoryType::PeopleTogether,
        "season_recap" => MemoryType::SeasonRecap,
        "year_in_review" => MemoryType::YearInReview,
        _ => MemoryType::Custom,
    }
}

fn legacy_type_str(t: LegacyMemoryType) -> &'static str {
    match t {
        LegacyMemoryType::OnThisDay => "on_this_day",
        LegacyMemoryType::Birthday => "birthday",
    }
}

async fn hydrate_memories(
    pool: &sqlx::PgPool,
    rows: Vec<sqlx::postgres::PgRow>,
    show_exif: bool,
) -> ApiResult<Vec<MemoryResponseDto>> {
    if rows.is_empty() {
        return Ok(Vec::new());
    }

    let mem_ids: Vec<Uuid> = rows.iter().map(|r| r.get::<Uuid, _>("id")).collect();
    let link_rows = sqlx::query(
        "SELECT ma.memory_id, ma.asset_id
           FROM memory_assets ma
           JOIN assets a ON a.id = ma.asset_id
          WHERE ma.memory_id = ANY($1)
            AND a.status NOT IN ('partial', 'deleted')
            AND a.visibility <> 'locked'
          ORDER BY ma.memory_id, ma.rank ASC, a.local_date_time ASC, a.id ASC",
    )
    .bind(&mem_ids)
    .fetch_all(pool)
    .await?;

    let mut per_mem_ids: HashMap<Uuid, Vec<Uuid>> = HashMap::new();
    let mut all_asset_ids = Vec::new();
    for lr in link_rows {
        let mid: Uuid = lr.get("memory_id");
        let aid: Uuid = lr.get("asset_id");
        per_mem_ids.entry(mid).or_default().push(aid);
        all_asset_ids.push(aid);
    }

    let hydrated_assets = fetch_assets_dtos_ordered(pool, &all_asset_ids, show_exif).await?;
    let by_asset_id: HashMap<Uuid, AssetResponseDto> = hydrated_assets
        .into_iter()
        .map(|a| (a.id.into_inner(), a))
        .collect();

    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let id: Uuid = r.get("id");
        let type_str: String = r.get("type");
        let assets = per_mem_ids
            .remove(&id)
            .unwrap_or_default()
            .into_iter()
            .filter_map(|aid| by_asset_id.get(&aid).cloned())
            .collect();
        out.push(MemoryResponseDto {
            id: MemoryId::from_uuid(id),
            owner_id: UserId::from_uuid(r.get("owner_id")),
            memory_type: parse_memory_type(&type_str),
            data: r.get("data"),
            is_saved: r.get("is_saved"),
            memory_at: r.get("memory_at"),
            seen_at: r.get("seen_at"),
            show_at: r.get("show_at"),
            hide_at: r.get("hide_at"),
            created_at: r.get("created_at"),
            updated_at: r.get("updated_at"),
            assets,
        });
    }
    Ok(out)
}

async fn fetch_single_memory(
    pool: &sqlx::PgPool,
    memory_id: Uuid,
    show_exif: bool,
) -> ApiResult<MemoryResponseDto> {
    let row = sqlx::query(
        "SELECT id, owner_id, type, data, is_saved, memory_at, seen_at, show_at, hide_at, created_at, updated_at
           FROM memories
          WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(memory_id)
    .fetch_optional(pool)
    .await?
    .ok_or_else(|| ApiError::NotFound("Memory not found".into()))?;

    let mut items = hydrate_memories(pool, vec![row], show_exif).await?;
    items
        .pop()
        .ok_or_else(|| ApiError::NotFound("Memory not found".into()))
}

fn push_memory_common_filters(
    qb: &mut QueryBuilder<Postgres>,
    owner_id: Uuid,
    for_date: Option<DateTime<Utc>>,
    is_saved: Option<bool>,
    is_trashed: Option<bool>,
) {
    qb.push("m.owner_id = ").push_bind(owner_id);
    if is_trashed == Some(true) {
        qb.push(" AND m.deleted_at IS NOT NULL");
    } else {
        qb.push(" AND m.deleted_at IS NULL");
    }
    if let Some(saved) = is_saved {
        qb.push(" AND m.is_saved = ").push_bind(saved);
    }
    if let Some(ts) = for_date {
        qb.push(" AND (m.show_at IS NULL OR m.show_at <= ")
            .push_bind(ts)
            .push(") AND (m.hide_at IS NULL OR m.hide_at > ")
            .push_bind(ts)
            .push(")");
    }
}

#[utoipa::path(
    get,
    path = "/memories",
    tag = "Memories",
    params(LegacyMemoriesParams),
    responses(
        (status = 200, description = "List legacy memories (strictly on_this_day and birthday)", body = Vec<MemoryResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn list_memories(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<LegacyMemoriesParams>,
) -> HttpResult<Json<Vec<MemoryResponseDto>>> {
    require_permission(&principal, Permission::MemoryRead)?;
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT m.id, m.owner_id, m.type, m.data, m.is_saved, m.memory_at, m.seen_at, m.show_at, m.hide_at, m.created_at, m.updated_at \
           FROM memories m WHERE ",
    );
    push_memory_common_filters(
        &mut qb,
        principal.user_id.into_inner(),
        params.for_date,
        params.is_saved,
        params.is_trashed,
    );

    // Enforce legacy compatibility rule: strictly on_this_day / birthday ONLY.
    if let Some(t) = params.memory_type {
        qb.push(" AND m.type = ").push_bind(legacy_type_str(t));
    } else {
        qb.push(" AND m.type IN ('on_this_day', 'birthday')");
    }

    let dir = match params.order.unwrap_or(AssetOrder::Desc) {
        AssetOrder::Asc => "ASC",
        AssetOrder::Desc => "DESC",
    };
    let limit = params.size.unwrap_or(200).clamp(1, 1000);
    qb.push(format!(" ORDER BY m.memory_at {dir}, m.id {dir} LIMIT "))
        .push_bind(limit);

    let rows = qb.build().fetch_all(state.db.pool()).await?;
    let memories = hydrate_memories(state.db.pool(), rows, principal.show_exif()).await?;
    Ok(Json(memories))
}

#[utoipa::path(
    post,
    path = "/memories",
    tag = "Memories",
    request_body = CreateMemoryRequest,
    responses(
        (status = 201, description = "Create a memory", body = MemoryResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn create_memory(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Json(req): Json<CreateMemoryRequest>,
) -> HttpResult<(StatusCode, Json<MemoryResponseDto>)> {
    require_permission(&principal, Permission::MemoryCreate)?;
    let owner_id = principal.user_id.into_inner();
    let unique_assets: Vec<Uuid> = {
        let mut seen = HashSet::new();
        req.asset_ids
            .iter()
            .copied()
            .filter(|id| seen.insert(*id))
            .collect()
    };

    if !unique_assets.is_empty() {
        let valid_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*)
               FROM assets
              WHERE id = ANY($1)
                AND owner_id = $2
                AND status NOT IN ('partial', 'deleted')
                AND visibility <> 'locked'",
        )
        .bind(&unique_assets)
        .bind(owner_id)
        .fetch_one(state.db.pool())
        .await?;

        if valid_count as usize != unique_assets.len() {
            return Err(ApiError::BadRequest(
                "all memory assets must exist, be owned by caller, and not be locked".into(),
            )
            .into());
        }
    }

    let mem_id = MemoryId::new().into_inner();
    let mut tx = state.db.begin().await?;
    sqlx::query(
        "INSERT INTO memories (id, owner_id, type, data, is_saved, memory_at, seen_at, show_at, hide_at)
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
    )
    .bind(mem_id)
    .bind(owner_id)
    .bind(req.memory_type.as_str())
    .bind(&req.data)
    .bind(req.is_saved)
    .bind(req.memory_at)
    .bind(req.seen_at)
    .bind(req.show_at)
    .bind(req.hide_at)
    .execute(tx.as_conn())
    .await?;

    for (rank, aid) in unique_assets.iter().enumerate() {
        sqlx::query("INSERT INTO memory_assets (memory_id, asset_id, rank) VALUES ($1, $2, $3)")
            .bind(mem_id)
            .bind(aid)
            .bind(rank as i16)
            .execute(tx.as_conn())
            .await?;
    }

    tx.commit().await?;
    let dto = fetch_single_memory(state.db.pool(), mem_id, principal.show_exif()).await?;
    Ok((StatusCode::CREATED, Json(dto)))
}

#[utoipa::path(
    get,
    path = "/memories/statistics",
    tag = "Memories",
    params(LegacyMemoriesParams),
    responses(
        (status = 200, description = "Legacy memory statistics", body = MemoryStatisticsResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_memories_statistics(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<LegacyMemoriesParams>,
) -> HttpResult<Json<MemoryStatisticsResponseDto>> {
    require_permission(&principal, Permission::MemoryStatistics)?;
    let mut qb: QueryBuilder<Postgres> =
        QueryBuilder::new("SELECT COUNT(*)::bigint FROM memories m WHERE ");
    push_memory_common_filters(
        &mut qb,
        principal.user_id.into_inner(),
        params.for_date,
        params.is_saved,
        params.is_trashed,
    );
    if let Some(t) = params.memory_type {
        qb.push(" AND m.type = ").push_bind(legacy_type_str(t));
    } else {
        qb.push(" AND m.type IN ('on_this_day', 'birthday')");
    }
    let total: i64 = qb.build_query_scalar().fetch_one(state.db.pool()).await?;
    Ok(Json(MemoryStatisticsResponseDto { total }))
}

#[utoipa::path(
    get,
    path = "/memories/smart",
    tag = "Smart Memories (v2027)",
    params(SmartMemoriesParams),
    responses(
        (status = 200, description = "List 2027 smart memories (trip, event, people_together, season_recap, year_in_review)", body = Vec<MemoryResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn list_smart_memories(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<SmartMemoriesParams>,
) -> HttpResult<Json<Vec<MemoryResponseDto>>> {
    require_permission(&principal, Permission::MemoryRead)?;
    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT m.id, m.owner_id, m.type, m.data, m.is_saved, m.memory_at, m.seen_at, m.show_at, m.hide_at, m.created_at, m.updated_at \
           FROM memories m WHERE ",
    );
    push_memory_common_filters(
        &mut qb,
        principal.user_id.into_inner(),
        None,
        params.is_saved,
        params.is_trashed,
    );

    if let Some(t) = params.memory_type {
        qb.push(" AND m.type = ").push_bind(t.as_str());
    } else if !params.include_legacy {
        qb.push(" AND m.type IN ('trip', 'event', 'people_together', 'season_recap', 'year_in_review', 'custom')");
    }

    let dir = match params.order.unwrap_or(AssetOrder::Desc) {
        AssetOrder::Asc => "ASC",
        AssetOrder::Desc => "DESC",
    };
    let limit = params.size.unwrap_or(200).clamp(1, 1000);
    qb.push(format!(" ORDER BY m.memory_at {dir}, m.id {dir} LIMIT "))
        .push_bind(limit);

    let rows = qb.build().fetch_all(state.db.pool()).await?;
    let memories = hydrate_memories(state.db.pool(), rows, principal.show_exif()).await?;
    Ok(Json(memories))
}

#[utoipa::path(
    post,
    path = "/memories/smart/generate",
    tag = "Smart Memories (v2027)",
    request_body(content = Option<GenerateSmartMemoriesRequest>, description = "Smart memory generator options"),
    responses(
        (status = 200, description = "Generated smart memories", body = Vec<GeneratedMemorySummaryDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn generate_smart_memories(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    body: Option<Json<GenerateSmartMemoriesRequest>>,
) -> HttpResult<Json<Vec<GeneratedMemorySummaryDto>>> {
    require_permission(&principal, Permission::MemoryCreate)?;
    let opts = body.map(|b| b.0).unwrap_or_default().into_options();
    let generated = SmartMemoryGenerator::new(state.db.clone())
        .generate_for_owner(principal.user_id, state.now(), &opts)
        .await?;
    Ok(Json(generated.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/memories/{id}",
    tag = "Memories",
    params(("id" = Uuid, Path, description = "Memory ID")),
    responses(
        (status = 200, description = "Get memory by ID", body = MemoryResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_memory(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<MemoryResponseDto>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::MemoryRead)?;
    }
    let eval = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    if !eval
        .check_access(&principal, ResourceKind::Memory, Permission::MemoryRead, id)
        .await?
    {
        return Err(ApiError::NotFound("Memory not found".into()).into());
    }
    let dto = fetch_single_memory(state.db.pool(), id, principal.show_exif()).await?;
    Ok(Json(dto))
}

#[utoipa::path(
    put,
    path = "/memories/{id}",
    tag = "Memories",
    params(("id" = Uuid, Path, description = "Memory ID")),
    request_body = UpdateMemoryRequest,
    responses(
        (status = 200, description = "Update memory", body = MemoryResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn update_memory(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateMemoryRequest>,
) -> HttpResult<Json<MemoryResponseDto>> {
    require_permission(&principal, Permission::MemoryUpdate)?;
    let eval = UnifiedAccessEvaluator::with_clock(state.db.clone(), state.clock.clone());
    if !eval
        .check_access(&principal, ResourceKind::Memory, Permission::MemoryUpdate, id)
        .await?
    {
        return Err(ApiError::NotFound("Memory not found or no write access".into()).into());
    }

    let current = sqlx::query(
        "SELECT is_saved, memory_at, seen_at, show_at, hide_at, data
           FROM memories
          WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .fetch_optional(state.db.pool())
    .await?
    .ok_or_else(|| ApiError::NotFound("Memory not found".into()))?;

    let is_saved = req.is_saved.unwrap_or_else(|| current.get("is_saved"));
    let memory_at = req.memory_at.unwrap_or_else(|| current.get("memory_at"));
    let seen_at = req.seen_at.or_else(|| current.get("seen_at"));
    let show_at = req.show_at.or_else(|| current.get("show_at"));
    let hide_at = req.hide_at.or_else(|| current.get("hide_at"));
    let data = req.data.unwrap_or_else(|| current.get("data"));

    sqlx::query(
        "UPDATE memories
            SET is_saved = $2,
                memory_at = $3,
                seen_at = $4,
                show_at = $5,
                hide_at = $6,
                data = $7
          WHERE id = $1 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(is_saved)
    .bind(memory_at)
    .bind(seen_at)
    .bind(show_at)
    .bind(hide_at)
    .bind(data)
    .execute(state.db.pool())
    .await?;

    let dto = fetch_single_memory(state.db.pool(), id, principal.show_exif()).await?;
    Ok(Json(dto))
}

#[utoipa::path(
    delete,
    path = "/memories/{id}",
    tag = "Memories",
    params(("id" = Uuid, Path, description = "Memory ID")),
    responses(
        (status = 204, description = "Delete memory"),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn delete_memory(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::MemoryDelete)?;
    let res = sqlx::query(
        "UPDATE memories
            SET deleted_at = $3
          WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(principal.user_id.into_inner())
    .bind(state.now())
    .execute(state.db.pool())
    .await?;

    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound("Memory not found".into()).into());
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/memories/{id}/assets",
    tag = "Memories",
    params(("id" = Uuid, Path, description = "Memory ID")),
    request_body = BulkIdsDto,
    responses(
        (status = 200, description = "Add assets to memory", body = Vec<BulkIdResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn add_memory_assets(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<BulkIdsDto>,
) -> HttpResult<Json<Vec<BulkIdResponseDto>>> {
    require_permission(&principal, Permission::MemoryAssetCreate)?;
    let owner_id = principal.user_id.into_inner();
    let owned: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM memories WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(owner_id)
    .fetch_optional(state.db.pool())
    .await?;
    if owned.is_none() {
        return Err(ApiError::NotFound("Memory not found".into()).into());
    }

    if req.ids.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let valid_assets: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
        "SELECT id
           FROM assets
          WHERE id = ANY($1)
            AND owner_id = $2
            AND status NOT IN ('partial', 'deleted')
            AND visibility <> 'locked'",
    )
    .bind(&req.ids)
    .bind(owner_id)
    .fetch_all(state.db.pool())
    .await?
    .into_iter()
    .collect();

    let max_rank: i16 = sqlx::query_scalar(
        "SELECT COALESCE(MAX(rank), -1)::smallint FROM memory_assets WHERE memory_id = $1",
    )
    .bind(id)
    .fetch_one(state.db.pool())
    .await?;
    let mut next_rank = max_rank.saturating_add(1);

    let mut results = Vec::with_capacity(req.ids.len());
    for aid in req.ids {
        if !valid_assets.contains(&aid) {
            results.push(BulkIdResponseDto {
                id: aid,
                success: false,
                error: Some("not_found_or_locked".into()),
            });
            continue;
        }
        sqlx::query(
            "INSERT INTO memory_assets (memory_id, asset_id, rank)
             VALUES ($1, $2, $3)
             ON CONFLICT (memory_id, asset_id) DO NOTHING",
        )
        .bind(id)
        .bind(aid)
        .bind(next_rank)
        .execute(state.db.pool())
        .await?;
        next_rank = next_rank.saturating_add(1);
        results.push(BulkIdResponseDto {
            id: aid,
            success: true,
            error: None,
        });
    }

    Ok(Json(results))
}

#[utoipa::path(
    delete,
    path = "/memories/{id}/assets",
    tag = "Memories",
    params(("id" = Uuid, Path, description = "Memory ID")),
    request_body = BulkIdsDto,
    responses(
        (status = 200, description = "Remove assets from memory", body = Vec<BulkIdResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn remove_memory_assets(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<BulkIdsDto>,
) -> HttpResult<Json<Vec<BulkIdResponseDto>>> {
    require_permission(&principal, Permission::MemoryAssetDelete)?;
    let owner_id = principal.user_id.into_inner();
    let owned: Option<Uuid> = sqlx::query_scalar(
        "SELECT id FROM memories WHERE id = $1 AND owner_id = $2 AND deleted_at IS NULL",
    )
    .bind(id)
    .bind(owner_id)
    .fetch_optional(state.db.pool())
    .await?;
    if owned.is_none() {
        return Err(ApiError::NotFound("Memory not found".into()).into());
    }

    let removed: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
        "DELETE FROM memory_assets
          WHERE memory_id = $1 AND asset_id = ANY($2)
          RETURNING asset_id",
    )
    .bind(id)
    .bind(&req.ids)
    .fetch_all(state.db.pool())
    .await?
    .into_iter()
    .collect();

    let results = req
        .ids
        .into_iter()
        .map(|aid| {
            let ok = removed.contains(&aid);
            BulkIdResponseDto {
                id: aid,
                success: ok,
                error: if ok { None } else { Some("not_found".into()) },
            }
        })
        .collect();

    Ok(Json(results))
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_memories))
        .routes(routes!(create_memory))
        .routes(routes!(get_memories_statistics))
        .routes(routes!(list_smart_memories))
        .routes(routes!(generate_smart_memories))
        .routes(routes!(get_memory))
        .routes(routes!(update_memory))
        .routes(routes!(delete_memory))
        .routes(routes!(add_memory_assets))
        .routes(routes!(remove_memory_assets))
}
