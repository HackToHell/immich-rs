use crate::registry::DistanceMetric;
use chrono::{DateTime, Utc};
use immich_core::{
    AiModelId, ApiError, ApiResult, AssetId, EmbeddingSpaceId, MlClient, Principal, SearchFilter,
};
use immich_db::search_compiler::MAX_SEARCH_LIMIT;
use immich_db::{compile_search_where, escape_like, AssetScope, Db};
use pgvector::HalfVector;
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

const RRF_K: f32 = 60.0;
const HNSW_MAX_SCAN_TUPLES: i64 = 4000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmbeddingModality {
    Image,
    VideoKeyframe,
    Caption,
    Audio,
}

impl EmbeddingModality {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Image => "image",
            Self::VideoKeyframe => "video_keyframe",
            Self::Caption => "caption",
            Self::Audio => "audio",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HybridSearchHit {
    pub asset_id: AssetId,
    pub score: f32,
}

#[derive(Clone)]
pub struct EmbeddingAndHybridSearchService {
    db: Db,
    ml: Arc<dyn MlClient>,
}

impl EmbeddingAndHybridSearchService {
    pub fn new(db: Db, ml: Arc<dyn MlClient>) -> Self {
        Self { db, ml }
    }

    /// Validate vector dimensions & finiteness and upsert a `HalfVector` into `asset_embeddings`.
    pub async fn store_asset_embedding(
        &self,
        asset_id: AssetId,
        space_id: EmbeddingSpaceId,
        model_id: AiModelId,
        modality: EmbeddingModality,
        frame_offset_ms: i32,
        vec: &[f32],
    ) -> ApiResult<()> {
        if frame_offset_ms < 0 {
            return Err(ApiError::BadRequest(
                "frame_offset_ms must be >= 0".into(),
            ));
        }
        if vec.is_empty() || vec.iter().any(|x| !x.is_finite()) {
            return Err(ApiError::BadRequest(
                "embedding vector must be non-empty and contain only finite values".into(),
            ));
        }

        let dims: Option<i32> = sqlx::query_scalar(
            "SELECT dimensions FROM embedding_spaces WHERE id = $1",
        )
        .bind(space_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let expected_dims = dims.ok_or_else(|| {
            ApiError::NotFound(format!("embedding space {space_id} not found"))
        })?;

        if vec.len() != expected_dims as usize {
            return Err(ApiError::BadRequest(format!(
                "embedding dimension mismatch for space {space_id}: expected {expected_dims}, got {}",
                vec.len()
            )));
        }

        let hv = HalfVector::from_f32_slice(vec);
        sqlx::query(
            "INSERT INTO asset_embeddings (
                embedding_space_id, asset_id, ai_model_id, modality, frame_offset_ms, embedding
             ) VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (embedding_space_id, asset_id, modality, frame_offset_ms)
             DO UPDATE SET
                ai_model_id = EXCLUDED.ai_model_id,
                embedding = EXCLUDED.embedding,
                created_at = clock_timestamp()",
        )
        .bind(space_id.into_inner())
        .bind(asset_id.into_inner())
        .bind(model_id.into_inner())
        .bind(modality.as_str())
        .bind(frame_offset_ms)
        .bind(&hv)
        .execute(self.db.pool())
        .await?;

        Ok(())
    }

    /// Hybrid dense + lexical search fused with Reciprocal Rank Fusion (`1 / (60 + rank)`).
    /// Enforces `immich_db::AssetScope::resolve` + `compile_search_where` on both branches.
    #[allow(clippy::too_many_arguments)]
    pub async fn hybrid_smart_search(
        &self,
        principal: &Principal,
        query_text: &str,
        filter: &SearchFilter,
        space_id: Option<EmbeddingSpaceId>,
        limit: i64,
        offset: i64,
        now: DateTime<Utc>,
    ) -> ApiResult<Vec<(AssetId, f32)>> {
        let trimmed = query_text.trim();
        if trimmed.is_empty() {
            return Err(ApiError::BadRequest(
                "hybrid search query_text must not be empty".into(),
            ));
        }

        // Resolve caller universe & access-check all referenced album/tag/person/library IDs
        let scope = AssetScope::resolve(&self.db, principal, filter, now, true).await?;

        let bounded_limit = limit.clamp(1, MAX_SEARCH_LIMIT);
        let bounded_offset = offset.max(0);
        // Oversample enough candidates for multi-frame video dedup + RRF + offset pagination
        let oversample = ((bounded_limit + bounded_offset) * 4).clamp(64, 4000);

        // Resolve embedding space (explicit or active 'clip' space)
        let (resolved_space_id, dims, metric_str): (Uuid, i32, String) = if let Some(sid) = space_id
        {
            sqlx::query_as(
                "SELECT id, dimensions, distance_metric FROM embedding_spaces WHERE id = $1",
            )
            .bind(sid.into_inner())
            .fetch_optional(self.db.pool())
            .await?
            .ok_or_else(|| ApiError::NotFound(format!("embedding space {sid} not found")))?
        } else {
            sqlx::query_as(
                "SELECT id, dimensions, distance_metric
                   FROM embedding_spaces
                  WHERE task = 'clip' AND is_active = true",
            )
            .fetch_optional(self.db.pool())
            .await?
            .ok_or_else(|| ApiError::NotFound("no active clip embedding space found".into()))?
        };

        if !(32..=4096).contains(&dims) {
            return Err(ApiError::Internal(format!(
                "invalid dimensions {dims} in embedding space {resolved_space_id}"
            )));
        }

        let metric = DistanceMetric::from_str_opt(&metric_str).unwrap_or(DistanceMetric::Cosine);

        // Encode query text via ML client
        let query_vec = self
            .ml
            .encode_text(EmbeddingSpaceId::from_uuid(resolved_space_id), trimmed)
            .await?;

        if query_vec.len() != dims as usize || query_vec.iter().any(|x| !x.is_finite()) {
            return Err(ApiError::Internal(format!(
                "ML encode_text returned {} dims, expected {dims}",
                query_vec.len()
            )));
        }
        let query_hv = HalfVector::from_f32_slice(&query_vec);

        // 1) Dense ANN search on literal embedding_space_id partition with pgvector 0.8 iterative_scan
        let dense_ids = self
            .run_dense_search(
                resolved_space_id,
                dims,
                metric,
                &query_hv,
                filter,
                &scope,
                oversample,
            )
            .await?;

        // 2) Lexical FTS + trigram search over captions, OCR, EXIF description, and filename
        let lexical_ids = self
            .run_lexical_search(trimmed, filter, &scope, oversample)
            .await?;

        // 3) Reciprocal Rank Fusion: score = sum(1 / (60 + rank))
        let mut rrf_scores: HashMap<Uuid, (f32, usize)> = HashMap::new();

        for (idx, id) in dense_ids.into_iter().enumerate() {
            let rank = idx + 1;
            let contrib = 1.0_f32 / (RRF_K + rank as f32);
            rrf_scores
                .entry(id)
                .and_modify(|(score, best_rank)| {
                    *score += contrib;
                    *best_rank = (*best_rank).min(rank);
                })
                .or_insert((contrib, rank));
        }

        for (idx, id) in lexical_ids.into_iter().enumerate() {
            let rank = idx + 1;
            let contrib = 1.0_f32 / (RRF_K + rank as f32);
            rrf_scores
                .entry(id)
                .and_modify(|(score, best_rank)| {
                    *score += contrib;
                    *best_rank = (*best_rank).min(rank);
                })
                .or_insert((contrib, rank));
        }

        let mut ranked: Vec<(Uuid, f32, usize)> = rrf_scores
            .into_iter()
            .map(|(id, (score, best_rank))| (id, score, best_rank))
            .collect();

        ranked.sort_by(|a, b| {
            b.1.total_cmp(&a.1)
                .then_with(|| a.2.cmp(&b.2))
                .then_with(|| a.0.cmp(&b.0))
        });

        let results = ranked
            .into_iter()
            .skip(bounded_offset as usize)
            .take(bounded_limit as usize)
            .map(|(id, score, _)| (AssetId::from_uuid(id), score))
            .collect();

        Ok(results)
    }

    #[allow(clippy::too_many_arguments)]
    async fn run_dense_search(
        &self,
        space_id: Uuid,
        dims: i32,
        metric: DistanceMetric,
        query_hv: &HalfVector,
        filter: &SearchFilter,
        scope: &AssetScope,
        oversample: i64,
    ) -> ApiResult<Vec<Uuid>> {
        let op = metric.pgvector_operator();
        let space_lit = space_id.hyphenated().to_string();

        let mut tx = self.db.begin().await?;
        sqlx::query("SET LOCAL hnsw.iterative_scan = relaxed_order")
            .execute(tx.as_conn())
            .await?;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "SET LOCAL hnsw.max_scan_tuples = {HNSW_MAX_SCAN_TUPLES}"
        )))
        .execute(tx.as_conn())
        .await?;

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
            "WITH ann_hits AS ( \
                SELECT ae.asset_id, \
                       ((ae.embedding::halfvec({dims})) {op} "
        ));
        qb.push_bind(query_hv.clone());
        qb.push(format!(
            "::halfvec({dims}))::real AS dist \
               FROM asset_embeddings ae \
               JOIN assets a ON a.id = ae.asset_id \
               LEFT JOIN asset_exif e ON e.asset_id = a.id \
              WHERE ae.embedding_space_id = '{space_lit}'::uuid \
                AND ("
        ));
        compile_search_where(filter, scope, &mut qb)?;
        qb.push(format!(
            ") \
              ORDER BY (ae.embedding::halfvec({dims})) {op} "
        ));
        qb.push_bind(query_hv.clone());
        qb.push(format!("::halfvec({dims}) ASC LIMIT "));
        qb.push_bind(oversample);
        qb.push(
            "), \
             dedup AS ( \
                SELECT DISTINCT ON (asset_id) asset_id, dist \
                  FROM ann_hits \
                 ORDER BY asset_id, dist ASC \
             ) \
             SELECT asset_id FROM dedup ORDER BY dist ASC",
        );

        let ids: Vec<Uuid> = qb.build_query_scalar().fetch_all(tx.as_conn()).await?;
        tx.commit().await?;
        Ok(ids)
    }

    async fn run_lexical_search(
        &self,
        query_text: &str,
        filter: &SearchFilter,
        scope: &AssetScope,
        oversample: i64,
    ) -> ApiResult<Vec<Uuid>> {
        let like_pat = format!("%{}%", escape_like(query_text));

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new("WITH params AS (SELECT ");
        qb.push_bind(query_text.to_string());
        qb.push("::text AS q, ");
        qb.push_bind(like_pat);
        qb.push(
            "::text AS pat) \
             SELECT a.id, \
                    (\
                      COALESCE((\
                          SELECT MAX(\
                              ts_rank_cd(ac.tsv, websearch_to_tsquery('english', p.q)) \
                              + CASE WHEN public.f_unaccent(ac.caption) ILIKE p.pat ESCAPE '\\' THEN 0.4 ELSE 0.0 END \
                              + CASE WHEN public.f_unaccent(ac.detailed_description) ILIKE p.pat ESCAPE '\\' THEN 0.25 ELSE 0.0 END \
                              + CASE WHEN EXISTS (SELECT 1 FROM unnest(ac.scene_tags) st WHERE lower(st) = lower(p.q)) THEN 0.5 ELSE 0.0 END\
                          ) \
                            FROM asset_captions ac \
                           WHERE ac.asset_id = a.id \
                             AND (ac.tsv @@ websearch_to_tsquery('english', p.q) \
                                  OR public.f_unaccent(ac.caption) ILIKE p.pat ESCAPE '\\' \
                                  OR public.f_unaccent(ac.detailed_description) ILIKE p.pat ESCAPE '\\' \
                                  OR EXISTS (SELECT 1 FROM unnest(ac.scene_tags) st WHERE lower(st) = lower(p.q)))\
                      ), 0.0) * 1.5 \
                      + COALESCE((\
                          SELECT ts_rank_cd(os.tsv, plainto_tsquery('simple', p.q)) \
                                 + CASE WHEN public.f_unaccent(os.text) ILIKE p.pat ESCAPE '\\' THEN 0.5 ELSE 0.0 END \
                                 + CASE WHEN public.f_unaccent(os.text) % public.f_unaccent(p.q) THEN 0.35 ELSE 0.0 END \
                            FROM ocr_search os \
                           WHERE os.asset_id = a.id \
                             AND (os.tsv @@ plainto_tsquery('simple', p.q) \
                                  OR public.f_unaccent(os.text) ILIKE p.pat ESCAPE '\\' \
                                  OR public.f_unaccent(os.text) % public.f_unaccent(p.q))\
                      ), 0.0) * 1.2 \
                      + CASE WHEN e.description IS NOT NULL AND (\
                            public.f_unaccent(e.description) ILIKE p.pat ESCAPE '\\' \
                            OR public.f_unaccent(e.description) % public.f_unaccent(p.q)\
                        ) THEN 0.7 + public.word_similarity(public.f_unaccent(p.q), public.f_unaccent(e.description)) \
                        ELSE 0.0 END \
                      + CASE WHEN public.f_unaccent(a.original_file_name) ILIKE p.pat ESCAPE '\\' \
                             OR public.f_unaccent(a.original_file_name) % public.f_unaccent(p.q) \
                        THEN 0.5 + public.word_similarity(public.f_unaccent(p.q), public.f_unaccent(a.original_file_name)) \
                        ELSE 0.0 END\
                    )::real AS lex_score \
               FROM params p, assets a \
               LEFT JOIN asset_exif e ON e.asset_id = a.id \
              WHERE (",
        );
        compile_search_where(filter, scope, &mut qb)?;
        qb.push(
            ") AND (\
                EXISTS (\
                    SELECT 1 FROM asset_captions ac \
                     WHERE ac.asset_id = a.id \
                       AND (ac.tsv @@ websearch_to_tsquery('english', p.q) \
                            OR public.f_unaccent(ac.caption) ILIKE p.pat ESCAPE '\\' \
                            OR public.f_unaccent(ac.detailed_description) ILIKE p.pat ESCAPE '\\' \
                            OR EXISTS (SELECT 1 FROM unnest(ac.scene_tags) st WHERE lower(st) = lower(p.q)))\
                ) \
                OR EXISTS (\
                    SELECT 1 FROM ocr_search os \
                     WHERE os.asset_id = a.id \
                       AND (os.tsv @@ plainto_tsquery('simple', p.q) \
                            OR public.f_unaccent(os.text) ILIKE p.pat ESCAPE '\\' \
                            OR public.f_unaccent(os.text) % public.f_unaccent(p.q))\
                ) \
                OR (e.description IS NOT NULL AND (\
                    public.f_unaccent(e.description) ILIKE p.pat ESCAPE '\\' \
                    OR public.f_unaccent(e.description) % public.f_unaccent(p.q)\
                )) \
                OR public.f_unaccent(a.original_file_name) ILIKE p.pat ESCAPE '\\' \
                OR public.f_unaccent(a.original_file_name) % public.f_unaccent(p.q)\
             ) \
             ORDER BY lex_score DESC, a.local_date_time DESC, a.id DESC \
             LIMIT ",
        );
        qb.push_bind(oversample);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        Ok(rows.into_iter().map(|r| r.get::<Uuid, _>("id")).collect())
    }
}
