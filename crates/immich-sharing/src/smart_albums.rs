use crate::access::UnifiedAccessEvaluator;
use crate::albums::asset_dto_from_row;
use chrono::Utc;
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, AssetId, AssetOrder, AssetResponseDto, Clock,
    ClusterGroupId, EmbeddingSpaceId, EvaluationMode, Job, Permission, Principal, ResourceKind,
    SearchFilter, SearchOrder, SearchOrderField, SmartAlbumId, SmartAlbumResponseDto, SystemClock,
    UserId,
};
use immich_db::search_compiler::MAX_SEARCH_LIMIT;
use immich_db::{search_asset_ids, AssetScope, Db, JobQueue};
use pgvector::HalfVector;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateSmartAlbumRequest {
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

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSmartAlbumRequest {
    pub name: Option<String>,
    pub description: Option<String>,
    pub filter_ast: Option<serde_json::Value>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub semantic_query: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub semantic_space_id: Option<Option<EmbeddingSpaceId>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub semantic_embedding: Option<Option<Vec<f32>>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub semantic_threshold: Option<Option<f32>>,
    pub order: Option<SearchOrder>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub max_assets: Option<Option<i32>>,
    pub evaluation_mode: Option<EvaluationMode>,
    pub include_partner_assets: Option<bool>,
    pub is_activity_enabled: Option<bool>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct SmartAlbumService {
    db: Db,
    access: UnifiedAccessEvaluator,
    jobs: JobQueue,
    clock: Arc<dyn Clock>,
}

impl SmartAlbumService {
    pub fn new(db: Db) -> Self {
        Self {
            access: UnifiedAccessEvaluator::new(db.clone()),
            jobs: JobQueue::new(db.clone()),
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self {
            access: UnifiedAccessEvaluator::with_clock(db.clone(), clock.clone()),
            jobs: JobQueue::new(db.clone()),
            db,
            clock,
        }
    }

    pub async fn create(
        &self,
        principal: &Principal,
        req: CreateSmartAlbumRequest,
    ) -> ApiResult<SmartAlbumResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create smart albums".into(),
            ));
        }

        let name = req.name.trim();
        if name.is_empty() {
            return Err(ApiError::BadRequest(
                "smart album name cannot be empty".into(),
            ));
        }

        let filter = parse_and_validate_filter(&req.filter_ast)?;
        let referenced_fields = filter.referenced_fields();
        let order = req.order.unwrap_or_default();
        let mode = req.evaluation_mode.unwrap_or(EvaluationMode::Materialized);
        let include_partner_assets = req.include_partner_assets.unwrap_or(false);
        let is_activity_enabled = req.is_activity_enabled.unwrap_or(true);

        if let Some(max) = req.max_assets
            && !(1..=10000).contains(&max)
        {
            return Err(ApiError::BadRequest(
                "maxAssets must be between 1 and 10000".into(),
            ));
        }
        if let Some(thresh) = req.semantic_threshold
            && !(0.0..=2.0).contains(&thresh)
        {
            return Err(ApiError::BadRequest(
                "semanticThreshold must be between 0.0 and 2.0".into(),
            ));
        }

        let sem_vec = req
            .semantic_embedding
            .as_deref()
            .map(HalfVector::from_f32_slice);
        let id = SmartAlbumId::new();
        let filter_json = serde_json::to_value(&filter)
            .map_err(|e| ApiError::Internal(format!("serialize filter_ast: {e}")))?;

        sqlx::query(
            "INSERT INTO smart_albums (
                id, owner_id, name, description, filter_schema_version, filter_ast, referenced_fields,
                semantic_query, semantic_space_id, semantic_embedding, semantic_threshold,
                sort_field, sort_direction, max_assets, evaluation_mode, include_partner_assets,
                is_activity_enabled
             ) VALUES ($1,$2,$3,$4,1,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16)",
        )
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .bind(name)
        .bind(&req.description)
        .bind(filter_json)
        .bind(&referenced_fields)
        .bind(&req.semantic_query)
        .bind(req.semantic_space_id.map(|s| s.into_inner()))
        .bind(sem_vec)
        .bind(req.semantic_threshold)
        .bind(sort_field_str(order.field))
        .bind(sort_dir_str(order.direction))
        .bind(req.max_assets)
        .bind(eval_mode_str(mode))
        .bind(include_partner_assets)
        .bind(is_activity_enabled)
        .execute(self.db.pool())
        .await?;

        if mode == EvaluationMode::Materialized {
            self.materialize_smart_album(id).await?;
        }

        self.get(principal, id).await
    }

    pub async fn list(&self, principal: &Principal) -> ApiResult<Vec<SmartAlbumResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list smart albums".into(),
            ));
        }

        let now = self.clock.now();
        let uid = principal.user_id.into_inner();
        let rows = sqlx::query(
            "SELECT sa.id, sa.owner_id, sa.name, sa.description, sa.filter_schema_version,
                    sa.filter_ast, sa.semantic_query, sa.semantic_space_id, sa.semantic_threshold,
                    sa.sort_field, sa.sort_direction, sa.max_assets, sa.evaluation_mode,
                    sa.include_partner_assets, sa.album_thumbnail_asset_id, sa.last_evaluated_at,
                    sa.created_at, sa.updated_at,
                    (SELECT COUNT(*) FROM smart_album_assets saa WHERE saa.smart_album_id = sa.id) AS asset_count
               FROM smart_albums sa
              WHERE sa.deleted_at IS NULL
                AND (
                    sa.owner_id = $1
                    OR EXISTS (
                        SELECT 1 FROM resource_grants rg
                         WHERE rg.smart_album_id = sa.id
                           AND (rg.expires_at IS NULL OR rg.expires_at > $2)
                           AND (
                               rg.grantee_user_id = $1
                               OR EXISTS (
                                   SELECT 1 FROM user_group_members ugm
                                   JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                   WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $1
                               )
                           )
                    )
                )
              ORDER BY sa.created_at DESC",
        )
        .bind(uid)
        .bind(now)
        .fetch_all(self.db.pool())
        .await?;

        rows.iter().map(smart_album_dto_from_row).collect()
    }

    pub async fn get(
        &self,
        principal: &Principal,
        id: SmartAlbumId,
    ) -> ApiResult<SmartAlbumResponseDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::SmartAlbum,
                Permission::SmartAlbumRead,
                id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("smart album not found or no access".into()));
        }

        let row = sqlx::query(
            "SELECT sa.id, sa.owner_id, sa.name, sa.description, sa.filter_schema_version,
                    sa.filter_ast, sa.semantic_query, sa.semantic_space_id, sa.semantic_threshold,
                    sa.sort_field, sa.sort_direction, sa.max_assets, sa.evaluation_mode,
                    sa.include_partner_assets, sa.album_thumbnail_asset_id, sa.last_evaluated_at,
                    sa.created_at, sa.updated_at,
                    (SELECT COUNT(*) FROM smart_album_assets saa WHERE saa.smart_album_id = sa.id) AS asset_count
               FROM smart_albums sa
              WHERE sa.id = $1 AND sa.deleted_at IS NULL",
        )
        .bind(id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("smart album not found".into()));
        };

        smart_album_dto_from_row(&row)
    }

    pub async fn update(
        &self,
        principal: &Principal,
        id: SmartAlbumId,
        req: UpdateSmartAlbumRequest,
    ) -> ApiResult<SmartAlbumResponseDto> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::SmartAlbum,
                Permission::SmartAlbumUpdate,
                id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden("no write access to smart album".into()));
        }

        let mut tx = self.db.begin().await?;
        let existing = sqlx::query(
            "SELECT name, description, filter_ast, referenced_fields, semantic_query,
                    semantic_space_id, semantic_embedding, semantic_threshold,
                    sort_field, sort_direction, max_assets, evaluation_mode,
                    include_partner_assets, is_activity_enabled
               FROM smart_albums
              WHERE id = $1 AND deleted_at IS NULL
              FOR UPDATE",
        )
        .bind(id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("smart album not found".into()));
        };

        let target_mode = req
            .evaluation_mode
            .map(|m| eval_mode_str(m).to_string())
            .unwrap_or_else(|| row.get("evaluation_mode"));

        // Reject live evaluation mode if a shared link targets this smart album
        if target_mode == "live" {
            let has_link: bool = sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM shared_links WHERE smart_album_id = $1)",
            )
            .bind(id.into_inner())
            .fetch_one(tx.as_conn())
            .await?;
            if has_link {
                return Err(ApiError::BadRequest(
                    "cannot switch to live evaluation mode while a shared link targets this smart album"
                        .into(),
                ));
            }
        }

        let name = match req.name {
            Some(n) if !n.trim().is_empty() => n.trim().to_string(),
            Some(_) => {
                return Err(ApiError::BadRequest(
                    "smart album name cannot be empty".into(),
                ))
            }
            None => row.get("name"),
        };
        let description: String = req.description.unwrap_or_else(|| row.get("description"));

        let (filter_ast, referenced_fields): (serde_json::Value, Vec<String>) =
            if let Some(raw_ast) = req.filter_ast {
                let parsed = parse_and_validate_filter(&raw_ast)?;
                let fields = parsed.referenced_fields();
                let val = serde_json::to_value(&parsed)
                    .map_err(|e| ApiError::Internal(format!("serialize filter_ast: {e}")))?;
                (val, fields)
            } else {
                (row.get("filter_ast"), row.get("referenced_fields"))
            };

        let semantic_query: Option<String> = match req.semantic_query {
            Some(v) => v,
            None => row.get("semantic_query"),
        };
        let semantic_space_id: Option<Uuid> = match req.semantic_space_id {
            Some(v) => v.map(|s| s.into_inner()),
            None => row.get("semantic_space_id"),
        };
        let semantic_embedding: Option<HalfVector> = match req.semantic_embedding {
            Some(Some(vec)) => Some(HalfVector::from_f32_slice(&vec)),
            Some(None) => None,
            None => row.get("semantic_embedding"),
        };
        let semantic_threshold: Option<f32> = match req.semantic_threshold {
            Some(Some(t)) => {
                if !(0.0..=2.0).contains(&t) {
                    return Err(ApiError::BadRequest(
                        "semanticThreshold must be between 0.0 and 2.0".into(),
                    ));
                }
                Some(t)
            }
            Some(None) => None,
            None => row.get("semantic_threshold"),
        };
        let (sort_field, sort_direction) = match req.order {
            Some(o) => (
                sort_field_str(o.field).to_string(),
                sort_dir_str(o.direction).to_string(),
            ),
            None => (row.get("sort_field"), row.get("sort_direction")),
        };
        let max_assets: Option<i32> = match req.max_assets {
            Some(Some(m)) => {
                if !(1..=10000).contains(&m) {
                    return Err(ApiError::BadRequest(
                        "maxAssets must be between 1 and 10000".into(),
                    ));
                }
                Some(m)
            }
            Some(None) => None,
            None => row.get("max_assets"),
        };
        let include_partner_assets: bool = req
            .include_partner_assets
            .unwrap_or_else(|| row.get("include_partner_assets"));
        let is_activity_enabled: bool = req
            .is_activity_enabled
            .unwrap_or_else(|| row.get("is_activity_enabled"));

        sqlx::query(
            "UPDATE smart_albums
                SET name = $2,
                    description = $3,
                    filter_ast = $4,
                    referenced_fields = $5,
                    semantic_query = $6,
                    semantic_space_id = $7,
                    semantic_embedding = $8,
                    semantic_threshold = $9,
                    sort_field = $10,
                    sort_direction = $11,
                    max_assets = $12,
                    evaluation_mode = $13,
                    include_partner_assets = $14,
                    is_activity_enabled = $15
              WHERE id = $1",
        )
        .bind(id.into_inner())
        .bind(name)
        .bind(description)
        .bind(filter_ast)
        .bind(referenced_fields)
        .bind(semantic_query)
        .bind(semantic_space_id)
        .bind(semantic_embedding)
        .bind(semantic_threshold)
        .bind(sort_field)
        .bind(sort_direction)
        .bind(max_assets)
        .bind(&target_mode)
        .bind(include_partner_assets)
        .bind(is_activity_enabled)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        if target_mode == "materialized" {
            self.materialize_smart_album(id).await?;
        }

        self.get(principal, id).await
    }

    pub async fn delete(&self, principal: &Principal, id: SmartAlbumId) -> ApiResult<()> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::SmartAlbum,
                Permission::SmartAlbumDelete,
                id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::Forbidden(
                "only smart album owner can delete".into(),
            ));
        }

        let res = sqlx::query(
            "DELETE FROM smart_albums WHERE id = $1 AND owner_id = $2",
        )
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .execute(self.db.pool())
        .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("smart album not found".into()));
        }
        Ok(())
    }

    pub async fn get_assets(
        &self,
        principal: &Principal,
        id: SmartAlbumId,
        limit: i64,
        offset: i64,
    ) -> ApiResult<Vec<AssetResponseDto>> {
        let allowed = self
            .access
            .check_access(
                principal,
                ResourceKind::SmartAlbum,
                Permission::SmartAlbumRead,
                id.into_inner(),
            )
            .await?;
        if !allowed {
            return Err(ApiError::NotFound("smart album not found or no access".into()));
        }

        let meta = sqlx::query(
            "SELECT owner_id, filter_ast, sort_field, sort_direction, evaluation_mode, include_partner_assets
               FROM smart_albums
              WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(meta) = meta else {
            return Err(ApiError::NotFound("smart album not found".into()));
        };

        let mode: String = meta.get("evaluation_mode");
        let show_exif = principal.show_exif();
        let clamped_limit = limit.clamp(1, MAX_SEARCH_LIMIT);
        let clamped_offset = offset.max(0);

        if mode == "live" {
            if principal.is_shared_link() {
                return Err(ApiError::Forbidden(
                    "live smart albums cannot be accessed via shared links".into(),
                ));
            }
            let owner_id: Uuid = meta.get("owner_id");
            let cg_id: Uuid =
                sqlx::query_scalar("SELECT cluster_group_id FROM users WHERE id = $1")
                    .bind(owner_id)
                    .fetch_one(self.db.pool())
                    .await?;
            let service_principal = Principal::service_for_user(
                UserId::from_uuid(owner_id),
                ClusterGroupId::from_uuid(cg_id),
            );
            let filter: SearchFilter = serde_json::from_value(meta.get("filter_ast"))
                .map_err(|e| ApiError::Internal(format!("invalid stored filter_ast: {e}")))?;
            let order = SearchOrder {
                field: parse_sort_field(meta.get::<String, _>("sort_field").as_str()),
                direction: parse_sort_dir(meta.get::<String, _>("sort_direction").as_str()),
            };
            let include_partners: bool = meta.get("include_partner_assets");
            let scope = AssetScope::resolve(
                &self.db,
                &service_principal,
                &filter,
                self.clock.now(),
                include_partners,
            )
            .await?;
            let matched_ids =
                search_asset_ids(&self.db, &filter, &scope, &order, clamped_limit, clamped_offset)
                    .await?;
            return self.fetch_asset_dtos_ordered(&matched_ids, show_exif).await;
        }

        let order_col = match meta.get::<String, _>("sort_field").as_str() {
            "localDateTime" => "a.local_date_time",
            "fileSizeInBytes" => "a.file_size_in_bytes",
            "rating" => "COALESCE(e.rating, 0)",
            _ => "a.file_created_at",
        };
        let order_dir = if meta.get::<String, _>("sort_direction") == "asc" {
            "ASC"
        } else {
            "DESC"
        };

        let sql = format!(
            "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                    e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                    e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                    e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                    e.rating, e.time_zone
               FROM smart_album_assets saa
               JOIN assets a ON a.id = saa.asset_id
               LEFT JOIN asset_exif e ON e.asset_id = a.id
              WHERE saa.smart_album_id = $1
                AND a.status NOT IN ('partial','deleted')
                AND a.visibility <> 'locked'
              ORDER BY {order_col} {order_dir}, a.id {order_dir}
              LIMIT $2 OFFSET $3"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(id.into_inner())
            .bind(clamped_limit)
            .bind(clamped_offset)
            .fetch_all(self.db.pool())
            .await?;

        Ok(rows
            .iter()
            .map(|r| asset_dto_from_row(r, show_exif))
            .collect())
    }

    /// Evaluate `filter_ast` using FROZEN `AssetScope::resolve` + `search_asset_ids` as a
    /// **non-elevated service principal** (`Principal::service_for_user`) with
    /// `include_partners = smart_album.include_partner_assets`, atomically replacing
    /// `smart_album_assets` and updating `last_evaluated_at`.
    pub async fn materialize_smart_album(&self, smart_album_id: SmartAlbumId) -> ApiResult<usize> {
        let row = sqlx::query(
            "SELECT sa.owner_id, sa.filter_ast, sa.semantic_space_id, sa.semantic_embedding,
                    sa.semantic_threshold, sa.sort_field, sa.sort_direction, sa.max_assets,
                    sa.include_partner_assets, u.cluster_group_id
               FROM smart_albums sa
               JOIN users u ON u.id = sa.owner_id
              WHERE sa.id = $1 AND sa.deleted_at IS NULL",
        )
        .bind(smart_album_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("smart album not found".into()));
        };

        let owner_id: Uuid = row.get("owner_id");
        let cluster_group_id: Uuid = row.get("cluster_group_id");
        let include_partner_assets: bool = row.get("include_partner_assets");
        let max_assets: i64 = row
            .get::<Option<i32>, _>("max_assets")
            .unwrap_or(1000)
            .clamp(1, 10000) as i64;
        let filter: SearchFilter = serde_json::from_value(row.get("filter_ast"))
            .map_err(|e| ApiError::Internal(format!("invalid filter_ast: {e}")))?;
        let order = SearchOrder {
            field: parse_sort_field(row.get::<String, _>("sort_field").as_str()),
            direction: parse_sort_dir(row.get::<String, _>("sort_direction").as_str()),
        };

        // Always use a NON-ELEVATED service principal: locked assets can NEVER surface!
        let service_principal = Principal::service_for_user(
            UserId::from_uuid(owner_id),
            ClusterGroupId::from_uuid(cluster_group_id),
        );
        let now = Utc::now();
        let scope = AssetScope::resolve(
            &self.db,
            &service_principal,
            &filter,
            now,
            include_partner_assets,
        )
        .await?;

        // Fetch matching IDs in deterministic batches up to max_assets
        let mut matched_ids = Vec::new();
        let mut offset = 0i64;
        while (matched_ids.len() as i64) < max_assets {
            let remaining = (max_assets - matched_ids.len() as i64).min(MAX_SEARCH_LIMIT);
            let batch =
                search_asset_ids(&self.db, &filter, &scope, &order, remaining, offset).await?;
            if batch.is_empty() {
                break;
            }
            let batch_len = batch.len() as i64;
            matched_ids.extend(batch);
            if batch_len < remaining {
                break;
            }
            offset += batch_len;
        }

        // Optional semantic vector filtering/scoring when semantic_space_id + semantic_embedding are set
        let semantic_space_id: Option<Uuid> = row.get("semantic_space_id");
        let semantic_embedding: Option<HalfVector> = row.get("semantic_embedding");
        let semantic_threshold: Option<f32> = row.get("semantic_threshold");

        let final_entries: Vec<(Uuid, Option<f32>)> =
            if let (Some(space_id), Some(vec)) = (semantic_space_id, semantic_embedding) {
                if matched_ids.is_empty() {
                    Vec::new()
                } else {
                    let dims: Option<i32> = sqlx::query_scalar(
                        "SELECT dimensions FROM embedding_spaces WHERE id = $1",
                    )
                    .bind(space_id)
                    .fetch_optional(self.db.pool())
                    .await?;
                    let dims = dims.ok_or_else(|| {
                        ApiError::NotFound("semantic embedding space not found".into())
                    })?;
                    let max_dist = semantic_threshold.unwrap_or(2.0) as f64;
                    let sql = format!(
                        "SELECT ae.asset_id, (ae.embedding::halfvec({dims}) <=> $2::halfvec({dims})) AS dist
                           FROM asset_embeddings ae
                          WHERE ae.embedding_space_id = $1
                            AND ae.asset_id = ANY($3)
                            AND ae.modality = 'image'
                            AND ae.frame_offset_ms = 0
                            AND (ae.embedding::halfvec({dims}) <=> $2::halfvec({dims})) <= $4
                          ORDER BY dist ASC
                          LIMIT $5"
                    );
                    let sem_rows = sqlx::query(sqlx::AssertSqlSafe(sql))
                        .bind(space_id)
                        .bind(&vec)
                        .bind(&matched_ids)
                        .bind(max_dist)
                        .bind(max_assets)
                        .fetch_all(self.db.pool())
                        .await?;
                    sem_rows
                        .into_iter()
                        .map(|r| {
                            let aid: Uuid = r.get("asset_id");
                            let dist: f64 = r.get("dist");
                            (aid, Some((1.0 - dist).max(0.0) as f32))
                        })
                        .collect()
                }
            } else {
                matched_ids.into_iter().map(|id| (id, None)).collect()
            };

        let mut tx = self.db.begin().await?;
        sqlx::query("DELETE FROM smart_album_assets WHERE smart_album_id = $1")
            .bind(smart_album_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        if !final_entries.is_empty() {
            let asset_uuids: Vec<Uuid> = final_entries.iter().map(|(id, _)| *id).collect();
            let scores: Vec<Option<f32>> = final_entries.iter().map(|(_, s)| *s).collect();
            sqlx::query(
                "INSERT INTO smart_album_assets (smart_album_id, asset_id, relevance_score)
                 SELECT $1, a.id, t.score
                   FROM UNNEST($2::uuid[], $3::real[]) AS t(aid, score)
                   JOIN assets a ON a.id = t.aid
                  WHERE a.status NOT IN ('partial','deleted')
                    AND a.visibility <> 'locked'
                 ON CONFLICT (smart_album_id, asset_id) DO UPDATE SET relevance_score = EXCLUDED.relevance_score",
            )
            .bind(smart_album_id.into_inner())
            .bind(&asset_uuids)
            .bind(&scores)
            .execute(tx.as_conn())
            .await?;
        }

        let first_thumb = final_entries.first().map(|(id, _)| *id);
        sqlx::query(
            "UPDATE smart_albums
                SET last_evaluated_at = clock_timestamp(),
                    album_thumbnail_asset_id = COALESCE(
                        CASE WHEN album_thumbnail_asset_id = ANY($2) THEN album_thumbnail_asset_id ELSE NULL END,
                        $3
                    )
              WHERE id = $1",
        )
        .bind(smart_album_id.into_inner())
        .bind(final_entries.iter().map(|(id, _)| *id).collect::<Vec<_>>())
        .bind(first_thumb)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(final_entries.len())
    }

    /// Find materialized smart albums whose `referenced_fields` intersect `changed_fields`
    /// (backed by the GIN index `idx_smart_albums_fields_gin`) and enqueue `SmartAlbumEvaluate`.
    pub async fn enqueue_affected_smart_albums(
        &self,
        owner_id: UserId,
        changed_fields: &[String],
    ) -> ApiResult<Vec<SmartAlbumId>> {
        if changed_fields.is_empty() {
            return Ok(Vec::new());
        }

        let mut tx = self.db.begin().await?;
        let ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT sa.id
               FROM smart_albums sa
              WHERE sa.deleted_at IS NULL
                AND sa.evaluation_mode = 'materialized'
                AND sa.referenced_fields && $2
                AND (
                    sa.owner_id = $1
                    OR (
                        sa.include_partner_assets = true
                        AND EXISTS (
                            SELECT 1 FROM v_partners vp
                             WHERE vp.shared_by_id = $1
                               AND vp.shared_with_id = sa.owner_id
                               AND vp.in_timeline = true
                        )
                    )
                )",
        )
        .bind(owner_id.into_inner())
        .bind(changed_fields)
        .fetch_all(tx.as_conn())
        .await?;

        let mut enqueued = Vec::with_capacity(ids.len());
        for raw_id in ids {
            let sid = SmartAlbumId::from_uuid(raw_id);
            self.jobs
                .enqueue(
                    &mut tx,
                    &Job::SmartAlbumEvaluate {
                        smart_album_id: sid,
                    },
                    0,
                    None,
                )
                .await?;
            enqueued.push(sid);
        }

        tx.commit().await?;
        if !enqueued.is_empty() {
            self.jobs
                .notify_coalesced(immich_core::QueueName::BackgroundTask.as_str())
                .await;
        }
        Ok(enqueued)
    }

    async fn fetch_asset_dtos_ordered(
        &self,
        ids: &[Uuid],
        show_exif: bool,
    ) -> ApiResult<Vec<AssetResponseDto>> {
        if ids.is_empty() {
            return Ok(Vec::new());
        }
        let rows = sqlx::query(
            "SELECT a.*, e.make, e.model, e.lens_model, e.exif_image_width, e.exif_image_height,
                    e.file_size_in_bytes AS exif_file_size, e.orientation, e.date_time_original,
                    e.modify_date, e.f_number, e.focal_length, e.iso, e.exposure_time,
                    e.latitude, e.longitude, e.city, e.state, e.country, e.description AS exif_description,
                    e.rating, e.time_zone
               FROM assets a
               LEFT JOIN asset_exif e ON e.asset_id = a.id
              WHERE a.id = ANY($1)
                AND a.status NOT IN ('partial','deleted')
                AND a.visibility <> 'locked'",
        )
        .bind(ids)
        .fetch_all(self.db.pool())
        .await?;

        let mut by_id: HashMap<Uuid, AssetResponseDto> = rows
            .iter()
            .map(|r| {
                let id: Uuid = r.get("id");
                (id, asset_dto_from_row(r, show_exif))
            })
            .collect();

        Ok(ids.iter().filter_map(|id| by_id.remove(id)).collect())
    }
}

fn parse_and_validate_filter(raw: &serde_json::Value) -> ApiResult<SearchFilter> {
    if contains_smart_album_reference(raw) {
        return Err(ApiError::BadRequest(
            "smart album filters cannot reference another smart album".into(),
        ));
    }
    let filter: SearchFilter = serde_json::from_value(raw.clone())
        .map_err(|e| ApiError::BadRequest(format!("invalid smart album filterAst: {e}")))?;
    filter.validate()?;
    if filter.could_match_locked() {
        return Err(ApiError::Forbidden(
            "smart albums cannot filter or expose locked vault assets".into(),
        ));
    }
    Ok(filter)
}

fn contains_smart_album_reference(val: &serde_json::Value) -> bool {
    match val {
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if k.eq_ignore_ascii_case("smartAlbumIds")
                    || k.eq_ignore_ascii_case("smart_album_ids")
                    || k.eq_ignore_ascii_case("smartAlbumId")
                    || k.eq_ignore_ascii_case("smart_album_id")
                {
                    return true;
                }
                if contains_smart_album_reference(v) {
                    return true;
                }
            }
            false
        }
        serde_json::Value::Array(arr) => arr.iter().any(contains_smart_album_reference),
        _ => false,
    }
}

fn sort_field_str(f: SearchOrderField) -> &'static str {
    match f {
        SearchOrderField::FileCreatedAt => "fileCreatedAt",
        SearchOrderField::LocalDateTime => "localDateTime",
        SearchOrderField::FileSizeInBytes => "fileSizeInBytes",
        SearchOrderField::Rating => "rating",
    }
}

fn parse_sort_field(s: &str) -> SearchOrderField {
    match s {
        "localDateTime" => SearchOrderField::LocalDateTime,
        "fileSizeInBytes" => SearchOrderField::FileSizeInBytes,
        "rating" => SearchOrderField::Rating,
        _ => SearchOrderField::FileCreatedAt,
    }
}

fn sort_dir_str(d: AssetOrder) -> &'static str {
    match d {
        AssetOrder::Asc => "asc",
        AssetOrder::Desc => "desc",
    }
}

fn parse_sort_dir(s: &str) -> AssetOrder {
    if s == "asc" {
        AssetOrder::Asc
    } else {
        AssetOrder::Desc
    }
}

fn eval_mode_str(m: EvaluationMode) -> &'static str {
    match m {
        EvaluationMode::Live => "live",
        EvaluationMode::Materialized => "materialized",
    }
}

fn parse_eval_mode(s: &str) -> EvaluationMode {
    if s == "live" {
        EvaluationMode::Live
    } else {
        EvaluationMode::Materialized
    }
}

fn smart_album_dto_from_row(row: &sqlx::postgres::PgRow) -> ApiResult<SmartAlbumResponseDto> {
    let filter_ast: SearchFilter = serde_json::from_value(row.get("filter_ast"))
        .map_err(|e| ApiError::Internal(format!("corrupt filter_ast: {e}")))?;
    Ok(SmartAlbumResponseDto {
        id: SmartAlbumId::from_uuid(row.get("id")),
        owner_id: UserId::from_uuid(row.get("owner_id")),
        name: row.get("name"),
        description: row.get("description"),
        filter_schema_version: row.get("filter_schema_version"),
        filter_ast,
        semantic_query: row.get("semantic_query"),
        semantic_space_id: row
            .get::<Option<Uuid>, _>("semantic_space_id")
            .map(EmbeddingSpaceId::from_uuid),
        semantic_threshold: row.get("semantic_threshold"),
        order: SearchOrder {
            field: parse_sort_field(row.get::<String, _>("sort_field").as_str()),
            direction: parse_sort_dir(row.get::<String, _>("sort_direction").as_str()),
        },
        max_assets: row.get("max_assets"),
        evaluation_mode: parse_eval_mode(row.get::<String, _>("evaluation_mode").as_str()),
        include_partner_assets: row.get("include_partner_assets"),
        album_thumbnail_asset_id: row
            .get::<Option<Uuid>, _>("album_thumbnail_asset_id")
            .map(AssetId::from_uuid),
        asset_count: row.get("asset_count"),
        last_evaluated_at: row.get("last_evaluated_at"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    })
}
