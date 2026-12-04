use chrono::{DateTime, Utc};
use immich_core::{AiModelId, ApiError, ApiResult, AssetId, OcrBoxOutput, VlmCaptionOutput};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetOcrRecord {
    pub id: Uuid,
    pub asset_id: AssetId,
    pub x1: f32,
    pub y1: f32,
    pub x2: f32,
    pub y2: f32,
    pub x3: f32,
    pub y3: f32,
    pub x4: f32,
    pub y4: f32,
    pub box_score: f32,
    pub text_score: f32,
    pub text: String,
    pub language: Option<String>,
    pub is_visible: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetCaptionRecord {
    pub asset_id: AssetId,
    pub ai_model_id: AiModelId,
    pub caption: String,
    pub detailed_description: String,
    pub scene_tags: Vec<String>,
    pub mood: Option<String>,
    pub aesthetic_score: Option<f32>,
    pub blur_score: Option<f32>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ObjectDetectionInput {
    pub label: String,
    pub confidence: f32,
    pub x1: f32,
    pub y1: f32,
    pub x2: f32,
    pub y2: f32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetDetectionRecord {
    pub id: Uuid,
    pub asset_id: AssetId,
    pub ai_model_id: AiModelId,
    pub label: String,
    pub confidence: f32,
    pub x1: f32,
    pub y1: f32,
    pub x2: f32,
    pub y2: f32,
    pub created_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct OcrAndCaptionService {
    db: Db,
}

impl OcrAndCaptionService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    /// Replace PP-OCRv6 boxes in `asset_ocr` and update aggregated `ocr_search` text.
    pub async fn save_ocr(
        &self,
        asset_id: AssetId,
        boxes: &[OcrBoxOutput],
    ) -> ApiResult<Vec<AssetOcrRecord>> {
        let mut tx = self.db.begin().await?;

        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM assets WHERE id = $1 AND status <> 'deleted')",
        )
        .bind(asset_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;
        if !exists {
            return Err(ApiError::NotFound(format!("asset {asset_id} not found")));
        }

        sqlx::query("DELETE FROM asset_ocr WHERE asset_id = $1")
            .bind(asset_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        let mut records = Vec::with_capacity(boxes.len());
        let mut text_parts = Vec::with_capacity(boxes.len());

        for b in boxes {
            let id = Uuid::now_v7();
            let row = sqlx::query(
                "INSERT INTO asset_ocr (
                    id, asset_id, x1, y1, x2, y2, x3, y3, x4, y4,
                    box_score, text_score, text, language, is_visible
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, true)
                 RETURNING id, asset_id, x1, y1, x2, y2, x3, y3, x4, y4,
                           box_score, text_score, text, language, is_visible, updated_at",
            )
            .bind(id)
            .bind(asset_id.into_inner())
            .bind(b.x1)
            .bind(b.y1)
            .bind(b.x2)
            .bind(b.y2)
            .bind(b.x3)
            .bind(b.y3)
            .bind(b.x4)
            .bind(b.y4)
            .bind(b.box_score)
            .bind(b.text_score)
            .bind(&b.text)
            .bind(&b.language)
            .fetch_one(tx.as_conn())
            .await?;

            let trimmed = b.text.trim();
            if !trimmed.is_empty() {
                text_parts.push(trimmed.to_string());
            }

            records.push(AssetOcrRecord {
                id: row.get("id"),
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                x1: row.get("x1"),
                y1: row.get("y1"),
                x2: row.get("x2"),
                y2: row.get("y2"),
                x3: row.get("x3"),
                y3: row.get("y3"),
                x4: row.get("x4"),
                y4: row.get("y4"),
                box_score: row.get("box_score"),
                text_score: row.get("text_score"),
                text: row.get("text"),
                language: row.get("language"),
                is_visible: row.get("is_visible"),
                updated_at: row.get("updated_at"),
            });
        }

        let aggregated = text_parts.join(" ");
        if aggregated.is_empty() {
            sqlx::query("DELETE FROM ocr_search WHERE asset_id = $1")
                .bind(asset_id.into_inner())
                .execute(tx.as_conn())
                .await?;
        } else {
            sqlx::query(
                "INSERT INTO ocr_search (asset_id, text)
                 VALUES ($1, $2)
                 ON CONFLICT (asset_id) DO UPDATE SET text = EXCLUDED.text",
            )
            .bind(asset_id.into_inner())
            .bind(&aggregated)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        Ok(records)
    }

    pub async fn get_asset_ocr(&self, asset_id: AssetId) -> ApiResult<Vec<AssetOcrRecord>> {
        let rows = sqlx::query(
            "SELECT id, asset_id, x1, y1, x2, y2, x3, y3, x4, y4,
                    box_score, text_score, text, language, is_visible, updated_at
               FROM asset_ocr
              WHERE asset_id = $1 AND is_visible = true
              ORDER BY y1 ASC, x1 ASC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| AssetOcrRecord {
                id: row.get("id"),
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                x1: row.get("x1"),
                y1: row.get("y1"),
                x2: row.get("x2"),
                y2: row.get("y2"),
                x3: row.get("x3"),
                y3: row.get("y3"),
                x4: row.get("x4"),
                y4: row.get("y4"),
                box_score: row.get("box_score"),
                text_score: row.get("text_score"),
                text: row.get("text"),
                language: row.get("language"),
                is_visible: row.get("is_visible"),
                updated_at: row.get("updated_at"),
            })
            .collect())
    }

    pub async fn get_ocr_text(&self, asset_id: AssetId) -> ApiResult<Option<String>> {
        let text: Option<String> =
            sqlx::query_scalar("SELECT text FROM ocr_search WHERE asset_id = $1")
                .bind(asset_id.into_inner())
                .fetch_optional(self.db.pool())
                .await?;
        Ok(text)
    }

    /// Upsert VLM caption, detailed description, scene tags, mood, aesthetic_score, and blur_score.
    pub async fn save_caption(
        &self,
        asset_id: AssetId,
        ai_model_id: AiModelId,
        output: &VlmCaptionOutput,
        blur_score: Option<f32>,
    ) -> ApiResult<AssetCaptionRecord> {
        let row = sqlx::query(
            "INSERT INTO asset_captions (
                asset_id, ai_model_id, caption, detailed_description,
                scene_tags, mood, aesthetic_score, blur_score
             ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
             ON CONFLICT (asset_id, ai_model_id)
             DO UPDATE SET
                caption = EXCLUDED.caption,
                detailed_description = EXCLUDED.detailed_description,
                scene_tags = EXCLUDED.scene_tags,
                mood = EXCLUDED.mood,
                aesthetic_score = EXCLUDED.aesthetic_score,
                blur_score = COALESCE(EXCLUDED.blur_score, asset_captions.blur_score),
                updated_at = clock_timestamp()
             RETURNING asset_id, ai_model_id, caption, detailed_description,
                       scene_tags, mood, aesthetic_score, blur_score, created_at, updated_at",
        )
        .bind(asset_id.into_inner())
        .bind(ai_model_id.into_inner())
        .bind(&output.caption)
        .bind(&output.detailed_description)
        .bind(&output.scene_tags)
        .bind(&output.mood)
        .bind(output.aesthetic_score)
        .bind(blur_score)
        .fetch_one(self.db.pool())
        .await?;

        Ok(AssetCaptionRecord {
            asset_id: AssetId::from_uuid(row.get("asset_id")),
            ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
            caption: row.get("caption"),
            detailed_description: row.get("detailed_description"),
            scene_tags: row.get("scene_tags"),
            mood: row.get("mood"),
            aesthetic_score: row.get("aesthetic_score"),
            blur_score: row.get("blur_score"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    pub async fn get_asset_captions(
        &self,
        asset_id: AssetId,
    ) -> ApiResult<Vec<AssetCaptionRecord>> {
        let rows = sqlx::query(
            "SELECT asset_id, ai_model_id, caption, detailed_description,
                    scene_tags, mood, aesthetic_score, blur_score, created_at, updated_at
               FROM asset_captions
              WHERE asset_id = $1
              ORDER BY updated_at DESC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| AssetCaptionRecord {
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
                caption: row.get("caption"),
                detailed_description: row.get("detailed_description"),
                scene_tags: row.get("scene_tags"),
                mood: row.get("mood"),
                aesthetic_score: row.get("aesthetic_score"),
                blur_score: row.get("blur_score"),
                created_at: row.get("created_at"),
                updated_at: row.get("updated_at"),
            })
            .collect())
    }

    /// Replace object detections (`asset_detections`) for `(asset_id, ai_model_id)`.
    pub async fn save_detections(
        &self,
        asset_id: AssetId,
        ai_model_id: AiModelId,
        detections: &[ObjectDetectionInput],
    ) -> ApiResult<Vec<AssetDetectionRecord>> {
        let mut tx = self.db.begin().await?;

        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM assets WHERE id = $1 AND status <> 'deleted')",
        )
        .bind(asset_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;
        if !exists {
            return Err(ApiError::NotFound(format!("asset {asset_id} not found")));
        }

        sqlx::query("DELETE FROM asset_detections WHERE asset_id = $1 AND ai_model_id = $2")
            .bind(asset_id.into_inner())
            .bind(ai_model_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        let mut records = Vec::with_capacity(detections.len());
        for det in detections {
            let id = Uuid::now_v7();
            let row = sqlx::query(
                "INSERT INTO asset_detections (
                    id, asset_id, ai_model_id, label, confidence, x1, y1, x2, y2
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
                 RETURNING id, asset_id, ai_model_id, label, confidence, x1, y1, x2, y2, created_at",
            )
            .bind(id)
            .bind(asset_id.into_inner())
            .bind(ai_model_id.into_inner())
            .bind(&det.label)
            .bind(det.confidence)
            .bind(det.x1)
            .bind(det.y1)
            .bind(det.x2)
            .bind(det.y2)
            .fetch_one(tx.as_conn())
            .await?;

            records.push(AssetDetectionRecord {
                id: row.get("id"),
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
                label: row.get("label"),
                confidence: row.get("confidence"),
                x1: row.get("x1"),
                y1: row.get("y1"),
                x2: row.get("x2"),
                y2: row.get("y2"),
                created_at: row.get("created_at"),
            });
        }

        tx.commit().await?;
        Ok(records)
    }

    pub async fn get_asset_detections(
        &self,
        asset_id: AssetId,
    ) -> ApiResult<Vec<AssetDetectionRecord>> {
        let rows = sqlx::query(
            "SELECT id, asset_id, ai_model_id, label, confidence, x1, y1, x2, y2, created_at
               FROM asset_detections
              WHERE asset_id = $1
              ORDER BY confidence DESC, label ASC",
        )
        .bind(asset_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|row| AssetDetectionRecord {
                id: row.get("id"),
                asset_id: AssetId::from_uuid(row.get("asset_id")),
                ai_model_id: AiModelId::from_uuid(row.get("ai_model_id")),
                label: row.get("label"),
                confidence: row.get("confidence"),
                x1: row.get("x1"),
                y1: row.get("y1"),
                x2: row.get("x2"),
                y2: row.get("y2"),
                created_at: row.get("created_at"),
            })
            .collect())
    }
}
