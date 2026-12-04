use chrono::{DateTime, Utc};
use immich_core::{AiModelId, ApiError, ApiResult, AssetId, EmbeddingSpaceId};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EmbeddingTask {
    Clip,
    Face,
    Caption,
    Audio,
}

impl EmbeddingTask {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Clip => "clip",
            Self::Face => "face",
            Self::Caption => "caption",
            Self::Audio => "audio",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "clip" => Some(Self::Clip),
            "face" => Some(Self::Face),
            "caption" => Some(Self::Caption),
            "audio" => Some(Self::Audio),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DistanceMetric {
    Cosine,
    L2,
    Ip,
}

impl DistanceMetric {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Cosine => "cosine",
            Self::L2 => "l2",
            Self::Ip => "ip",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "cosine" => Some(Self::Cosine),
            "l2" => Some(Self::L2),
            "ip" => Some(Self::Ip),
            _ => None,
        }
    }

    pub fn pgvector_operator(&self) -> &'static str {
        match self {
            Self::Cosine => "<=>",
            Self::L2 => "<->",
            Self::Ip => "<#>",
        }
    }

    pub fn halfvec_ops_class(&self) -> &'static str {
        match self {
            Self::Cosine => "halfvec_cosine_ops",
            Self::L2 => "halfvec_l2_ops",
            Self::Ip => "halfvec_ip_ops",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum AiTaskStatus {
    Pending,
    Running,
    Completed,
    Failed,
    Skipped,
}

impl AiTaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
            Self::Skipped => "skipped",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmbeddingSpaceDto {
    pub id: EmbeddingSpaceId,
    pub name: String,
    pub task: String,
    pub dimensions: i32,
    pub distance_metric: String,
    pub is_active: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AiModelDto {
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertAiModelRequest {
    pub embedding_space_id: Option<EmbeddingSpaceId>,
    pub task: String,
    pub model_name: String,
    pub model_version: String,
    pub provider: String,
    pub is_active: bool,
    pub config: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetAiStateDto {
    pub asset_id: AssetId,
    pub task: String,
    pub ai_model_id: AiModelId,
    pub status: String,
    pub attempts: i16,
    pub last_error: Option<String>,
    pub completed_at: Option<DateTime<Utc>>,
    pub updated_at: DateTime<Utc>,
}

const VALID_MODEL_TASKS: &[&str] = &[
    "clip_visual",
    "clip_text",
    "face_detect",
    "face_embed",
    "ocr",
    "vlm_caption",
    "object_detect",
    "aesthetic",
    "audio_transcribe",
];

#[derive(Clone)]
pub struct AiModelRegistryService {
    db: Db,
}

impl AiModelRegistryService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    /// Create a new logical embedding space, insert into `embedding_spaces`,
    /// and invoke `public.ensure_embedding_space_partition(id, dims)` to create
    /// its LIST partition, `vector_dims` CHECK constraint, and HNSW expression index.
    pub async fn create_embedding_space(
        &self,
        name: &str,
        task: EmbeddingTask,
        dims: i32,
        metric: DistanceMetric,
    ) -> ApiResult<EmbeddingSpaceDto> {
        let trimmed = name.trim();
        if trimmed.is_empty() {
            return Err(ApiError::BadRequest(
                "embedding space name must not be empty".into(),
            ));
        }
        if !(32..=4096).contains(&dims) {
            return Err(ApiError::BadRequest(format!(
                "embedding dimensions must be between 32 and 4096, got {dims}"
            )));
        }

        let id = EmbeddingSpaceId::new();
        let mut tx = self.db.begin().await?;

        let row = sqlx::query(
            "INSERT INTO embedding_spaces (id, name, task, dimensions, distance_metric, is_active)
             VALUES ($1, $2, $3, $4, $5, false)
             RETURNING id, name, task, dimensions, distance_metric, is_active, created_at",
        )
        .bind(id.into_inner())
        .bind(trimmed)
        .bind(task.as_str())
        .bind(dims)
        .bind(metric.as_str())
        .fetch_one(tx.as_conn())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23505")
            {
                return ApiError::Conflict(format!(
                    "embedding space '{trimmed}' already exists"
                ));
            }
            ApiError::Database(e)
        })?;

        // Create LIST partition + CHECK (vector_dims(embedding) = dims) + HNSW expression index
        let part_name: String =
            sqlx::query_scalar("SELECT public.ensure_embedding_space_partition($1, $2)")
                .bind(id.into_inner())
                .bind(dims)
                .fetch_one(tx.as_conn())
                .await?;

        // If this is a face embedding space, also ensure a partial HNSW index on `face_embeddings`.
        if task == EmbeddingTask::Face {
            let clean_id = id.into_inner().to_string().replace('-', "_");
            let face_idx = format!("idx_face_hnsw_{clean_id}");
            let ops = metric.halfvec_ops_class();
            let ddl = format!(
                "CREATE INDEX IF NOT EXISTS {face_idx} ON face_embeddings \
                 USING hnsw ((embedding::halfvec({dims})) {ops}) \
                 WITH (m = 16, ef_construction = 200) \
                 WHERE embedding_space_id = '{}'::uuid",
                id.into_inner()
            );
            sqlx::query(sqlx::AssertSqlSafe(ddl))
                .execute(tx.as_conn())
                .await?;
        }

        tx.commit().await?;
        tracing::info!(
            space_id = %id,
            name = trimmed,
            partition = %part_name,
            dims,
            "created embedding space and partition"
        );

        Ok(row_to_space_dto(&row))
    }

    /// Zero-downtime atomic swap of `is_active` for `space_id`'s task.
    pub async fn activate_embedding_space(
        &self,
        space_id: EmbeddingSpaceId,
    ) -> ApiResult<EmbeddingSpaceDto> {
        let mut tx = self.db.begin().await?;

        let existing = sqlx::query(
            "SELECT id, task, dimensions FROM embedding_spaces WHERE id = $1 FOR UPDATE",
        )
        .bind(space_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("embedding space {space_id} not found")))?;

        let task: String = existing.get("task");
        let dims: i32 = existing.get("dimensions");

        // Ensure partition is present before making space active
        sqlx::query("SELECT public.ensure_embedding_space_partition($1, $2)")
            .bind(space_id.into_inner())
            .bind(dims)
            .execute(tx.as_conn())
            .await?;

        // Deactivate current active space for this task first to satisfy uq_embedding_spaces_active_per_task
        sqlx::query(
            "UPDATE embedding_spaces
                SET is_active = false
              WHERE task = $1 AND is_active = true AND id <> $2",
        )
        .bind(&task)
        .bind(space_id.into_inner())
        .execute(tx.as_conn())
        .await?;

        let updated = sqlx::query(
            "UPDATE embedding_spaces
                SET is_active = true
              WHERE id = $1
             RETURNING id, name, task, dimensions, distance_metric, is_active, created_at",
        )
        .bind(space_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(row_to_space_dto(&updated))
    }

    pub async fn get_embedding_space(
        &self,
        space_id: EmbeddingSpaceId,
    ) -> ApiResult<EmbeddingSpaceDto> {
        let row = sqlx::query(
            "SELECT id, name, task, dimensions, distance_metric, is_active, created_at
               FROM embedding_spaces
              WHERE id = $1",
        )
        .bind(space_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("embedding space {space_id} not found")))?;
        Ok(row_to_space_dto(&row))
    }

    pub async fn get_active_embedding_space(
        &self,
        task: EmbeddingTask,
    ) -> ApiResult<EmbeddingSpaceDto> {
        let row = sqlx::query(
            "SELECT id, name, task, dimensions, distance_metric, is_active, created_at
               FROM embedding_spaces
              WHERE task = $1 AND is_active = true",
        )
        .bind(task.as_str())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| {
            ApiError::NotFound(format!("no active embedding space for task '{}'", task.as_str()))
        })?;
        Ok(row_to_space_dto(&row))
    }

    pub async fn list_embedding_spaces(
        &self,
        task: Option<EmbeddingTask>,
    ) -> ApiResult<Vec<EmbeddingSpaceDto>> {
        let rows = if let Some(t) = task {
            sqlx::query(
                "SELECT id, name, task, dimensions, distance_metric, is_active, created_at
                   FROM embedding_spaces
                  WHERE task = $1
                  ORDER BY created_at ASC, name ASC",
            )
            .bind(t.as_str())
            .fetch_all(self.db.pool())
            .await?
        } else {
            sqlx::query(
                "SELECT id, name, task, dimensions, distance_metric, is_active, created_at
                   FROM embedding_spaces
                  ORDER BY task ASC, created_at ASC, name ASC",
            )
            .fetch_all(self.db.pool())
            .await?
        };
        Ok(rows.iter().map(row_to_space_dto).collect())
    }

    pub async fn delete_embedding_space(&self, space_id: EmbeddingSpaceId) -> ApiResult<()> {
        let mut tx = self.db.begin().await?;
        let is_active: Option<bool> = sqlx::query_scalar(
            "SELECT is_active FROM embedding_spaces WHERE id = $1 FOR UPDATE",
        )
        .bind(space_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        match is_active {
            None => {
                return Err(ApiError::NotFound(format!(
                    "embedding space {space_id} not found"
                )))
            }
            Some(true) => {
                return Err(ApiError::Conflict(
                    "cannot delete an active embedding space; activate a replacement first".into(),
                ))
            }
            Some(false) => {}
        }

        sqlx::query("DELETE FROM embedding_spaces WHERE id = $1")
            .bind(space_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        Ok(())
    }

    pub async fn upsert_ai_model(&self, req: UpsertAiModelRequest) -> ApiResult<AiModelDto> {
        if !VALID_MODEL_TASKS.contains(&req.task.as_str()) {
            return Err(ApiError::BadRequest(format!(
                "invalid ai_models task: {}",
                req.task
            )));
        }
        let model_name = req.model_name.trim();
        let model_version = req.model_version.trim();
        let provider = req.provider.trim();
        if model_name.is_empty() || model_version.is_empty() || provider.is_empty() {
            return Err(ApiError::BadRequest(
                "model_name, model_version, and provider must not be empty".into(),
            ));
        }

        let row = sqlx::query(
            "INSERT INTO ai_models (
                id, embedding_space_id, task, model_name, model_version, provider, is_active, config
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (task, model_name, model_version)
             DO UPDATE SET
                embedding_space_id = EXCLUDED.embedding_space_id,
                provider = EXCLUDED.provider,
                is_active = EXCLUDED.is_active,
                config = EXCLUDED.config
             RETURNING id, embedding_space_id, task, model_name, model_version, provider, is_active, config, created_at",
        )
        .bind(AiModelId::new().into_inner())
        .bind(req.embedding_space_id.map(|s| s.into_inner()))
        .bind(&req.task)
        .bind(model_name)
        .bind(model_version)
        .bind(provider)
        .bind(req.is_active)
        .bind(&req.config)
        .fetch_one(self.db.pool())
        .await?;

        Ok(row_to_model_dto(&row))
    }

    pub async fn get_ai_model(&self, id: AiModelId) -> ApiResult<AiModelDto> {
        let row = sqlx::query(
            "SELECT id, embedding_space_id, task, model_name, model_version, provider, is_active, config, created_at
               FROM ai_models
              WHERE id = $1",
        )
        .bind(id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("ai model {id} not found")))?;
        Ok(row_to_model_dto(&row))
    }

    pub async fn list_ai_models(&self, task: Option<&str>) -> ApiResult<Vec<AiModelDto>> {
        let rows = if let Some(t) = task {
            sqlx::query(
                "SELECT id, embedding_space_id, task, model_name, model_version, provider, is_active, config, created_at
                   FROM ai_models
                  WHERE task = $1
                  ORDER BY created_at ASC, model_name ASC",
            )
            .bind(t)
            .fetch_all(self.db.pool())
            .await?
        } else {
            sqlx::query(
                "SELECT id, embedding_space_id, task, model_name, model_version, provider, is_active, config, created_at
                   FROM ai_models
                  ORDER BY task ASC, created_at ASC, model_name ASC",
            )
            .fetch_all(self.db.pool())
            .await?
        };
        Ok(rows.iter().map(row_to_model_dto).collect())
    }

    pub async fn set_ai_model_active(
        &self,
        id: AiModelId,
        is_active: bool,
    ) -> ApiResult<AiModelDto> {
        let row = sqlx::query(
            "UPDATE ai_models
                SET is_active = $2
              WHERE id = $1
             RETURNING id, embedding_space_id, task, model_name, model_version, provider, is_active, config, created_at",
        )
        .bind(id.into_inner())
        .bind(is_active)
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("ai model {id} not found")))?;
        Ok(row_to_model_dto(&row))
    }

    pub async fn delete_ai_model(&self, id: AiModelId) -> ApiResult<()> {
        let res = sqlx::query("DELETE FROM ai_models WHERE id = $1")
            .bind(id.into_inner())
            .execute(self.db.pool())
            .await?;
        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound(format!("ai model {id} not found")));
        }
        Ok(())
    }

    /// Upsert per-asset, per-model AI pipeline state (`asset_ai_state`).
    pub async fn track_asset_ai_state(
        &self,
        asset_id: AssetId,
        task: &str,
        ai_model_id: AiModelId,
        status: AiTaskStatus,
        last_error: Option<&str>,
    ) -> ApiResult<AssetAiStateDto> {
        if task.trim().is_empty() {
            return Err(ApiError::BadRequest("task must not be empty".into()));
        }

        let initial_attempts: i16 = if matches!(status, AiTaskStatus::Running | AiTaskStatus::Failed) {
            1
        } else {
            0
        };

        let row = sqlx::query(
            "INSERT INTO asset_ai_state (
                asset_id, task, ai_model_id, status, attempts, last_error, completed_at
             ) VALUES (
                $1, $2, $3, $4, $5, $6,
                CASE WHEN $4 = 'completed' THEN clock_timestamp() ELSE NULL END
             )
             ON CONFLICT (asset_id, task, ai_model_id)
             DO UPDATE SET
                status = EXCLUDED.status,
                attempts = CASE
                    WHEN EXCLUDED.status IN ('running', 'failed') THEN asset_ai_state.attempts + 1
                    ELSE asset_ai_state.attempts
                END,
                last_error = EXCLUDED.last_error,
                completed_at = CASE
                    WHEN EXCLUDED.status = 'completed' THEN clock_timestamp()
                    WHEN EXCLUDED.status IN ('pending', 'running') THEN NULL
                    ELSE asset_ai_state.completed_at
                END,
                updated_at = clock_timestamp()
             RETURNING asset_id, task, ai_model_id, status, attempts, last_error, completed_at, updated_at",
        )
        .bind(asset_id.into_inner())
        .bind(task)
        .bind(ai_model_id.into_inner())
        .bind(status.as_str())
        .bind(initial_attempts)
        .bind(last_error)
        .fetch_one(self.db.pool())
        .await?;

        Ok(AssetAiStateDto {
            asset_id: AssetId::from_uuid(row.get("asset_id")),
            task: row.get("task"),
            ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
            status: row.get("status"),
            attempts: row.get("attempts"),
            last_error: row.get("last_error"),
            completed_at: row.get("completed_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn list_asset_ai_state(&self, asset_id: AssetId) -> ApiResult<Vec<AssetAiStateDto>> {
        let rows = sqlx::query(
            "SELECT asset_id, task, ai_model_id, status, attempts, last_error, completed_at, updated_at
               FROM asset_ai_state
              WHERE asset_id = $1
              ORDER BY task ASC, updated_at DESC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| AssetAiStateDto {
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                task: row.get("task"),
                ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
                status: row.get("status"),
                attempts: row.get("attempts"),
                last_error: row.get("last_error"),
                completed_at: row.get("completed_at"),
                updated_at: row.get("updated_at"),
            })
            .collect())
    }
}

fn row_to_space_dto(row: &sqlx::postgres::PgRow) -> EmbeddingSpaceDto {
    let id: Uuid = row.get("id");
    EmbeddingSpaceDto {
        id: EmbeddingSpaceId::from_uuid(id),
        name: row.get("name"),
        task: row.get("task"),
        dimensions: row.get("dimensions"),
        distance_metric: row.get("distance_metric"),
        is_active: row.get("is_active"),
        created_at: row.get("created_at"),
    }
}

fn row_to_model_dto(row: &sqlx::postgres::PgRow) -> AiModelDto {
    let id: Uuid = row.get("id");
    let space_id: Option<Uuid> = row.get("embedding_space_id");
    AiModelDto {
        id: AiModelId::from_uuid(id),
        embedding_space_id: space_id.map(EmbeddingSpaceId::from_uuid),
        task: row.get("task"),
        model_name: row.get("model_name"),
        model_version: row.get("model_version"),
        provider: row.get("provider"),
        is_active: row.get("is_active"),
        config: row.get("config"),
        created_at: row.get("created_at"),
    }
}
