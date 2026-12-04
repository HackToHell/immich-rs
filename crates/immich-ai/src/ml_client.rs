use async_trait::async_trait;
use base64::Engine as _;
use bytes::Bytes;
use immich_config::{AppConfig, SystemConfigMachineLearningDto};
use immich_core::{
    ApiError, ApiResult, DetectedFaceOutput, EmbeddingSpaceId, MlClient, OcrBoxOutput,
    TimeoutPolicy, VlmCaptionOutput, with_timeout,
};
use immich_db::Db;
use reqwest::multipart::{Form, Part};
use serde::Deserialize;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock, Semaphore};

#[derive(Debug, Clone)]
pub struct MlClientConfig {
    pub max_concurrent_requests: usize,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_cooldown: Duration,
    pub clip_model_name: String,
    pub face_model_name: String,
    pub ocr_model_name: String,
    pub vlm_model_name: String,
    pub ocr_min_recognition_score: f32,
}

impl Default for MlClientConfig {
    fn default() -> Self {
        Self {
            max_concurrent_requests: 8,
            circuit_breaker_threshold: 3,
            circuit_breaker_cooldown: Duration::from_secs(30),
            clip_model_name: "ViT-B-32__openai".to_string(),
            face_model_name: "buffalo_l".to_string(),
            ocr_model_name: "PP-OCRv5_mobile".to_string(),
            vlm_model_name: "immich-vlm-2027".to_string(),
            ocr_min_recognition_score: 0.8,
        }
    }
}

#[derive(Debug, Clone)]
struct EndpointHealth {
    base_url: String,
    consecutive_failures: u32,
    open_until: Option<Instant>,
}

#[derive(Debug, Clone)]
pub struct SpaceModelPair {
    pub visual_model: String,
    pub text_model: String,
}

#[derive(Debug, thiserror::Error)]
enum MlDecodeError {
    #[error("invalid ML embedding payload: {0}")]
    InvalidEmbedding(String),
    #[error("missing task output `{0}` in ML response")]
    MissingTask(&'static str),
}

impl From<MlDecodeError> for ApiError {
    fn from(err: MlDecodeError) -> Self {
        ApiError::Internal(err.to_string())
    }
}

/// Immich ML v2 HTTP client (`POST /predict`) with multi-URL failover,
/// bounded concurrency, connect/request timeouts, and consecutive-failure circuit breaker.
#[derive(Clone)]
pub struct ImmichMlHttpClient {
    http: reqwest::Client,
    timeouts: TimeoutPolicy,
    config: MlClientConfig,
    semaphore: Arc<Semaphore>,
    endpoints: Arc<Mutex<Vec<EndpointHealth>>>,
    rr_cursor: Arc<AtomicUsize>,
    space_models: Arc<RwLock<HashMap<EmbeddingSpaceId, SpaceModelPair>>>,
    db: Option<Db>,
}

impl ImmichMlHttpClient {
    pub fn new(
        urls: Vec<String>,
        timeouts: TimeoutPolicy,
        config: MlClientConfig,
    ) -> ApiResult<Self> {
        Self::build(urls, timeouts, config, None)
    }

    pub fn with_db(
        urls: Vec<String>,
        timeouts: TimeoutPolicy,
        config: MlClientConfig,
        db: Db,
    ) -> ApiResult<Self> {
        Self::build(urls, timeouts, config, Some(db))
    }

    pub fn from_app_config(
        app: &AppConfig,
        ml_cfg: &SystemConfigMachineLearningDto,
        db: Option<Db>,
    ) -> ApiResult<Self> {
        let urls = if ml_cfg.urls.is_empty() {
            app.ml_urls.clone()
        } else {
            ml_cfg.urls.clone()
        };
        let cfg = MlClientConfig {
            clip_model_name: ml_cfg.clip_model_name.clone(),
            face_model_name: ml_cfg.facial_recognition_model_name.clone(),
            ocr_min_recognition_score: ml_cfg.ocr_min_recognition_score,
            ..MlClientConfig::default()
        };
        Self::build(urls, app.timeouts.clone(), cfg, db)
    }

    fn build(
        urls: Vec<String>,
        timeouts: TimeoutPolicy,
        config: MlClientConfig,
        db: Option<Db>,
    ) -> ApiResult<Self> {
        let normalized: Vec<EndpointHealth> = urls
            .into_iter()
            .map(|u| u.trim().trim_end_matches('/').to_string())
            .filter(|u| !u.is_empty())
            .map(|base_url| EndpointHealth {
                base_url,
                consecutive_failures: 0,
                open_until: None,
            })
            .collect();

        if normalized.is_empty() {
            return Err(ApiError::BadRequest(
                "at least one Immich ML URL must be configured".into(),
            ));
        }

        for ep in &normalized {
            if !ep.base_url.starts_with("http://") && !ep.base_url.starts_with("https://") {
                return Err(ApiError::BadRequest(format!(
                    "invalid ML URL scheme: {}",
                    ep.base_url
                )));
            }
        }

        let http = reqwest::Client::builder()
            .connect_timeout(timeouts.ml_connect())
            .timeout(timeouts.ml_request())
            .build()
            .map_err(|e| ApiError::Internal(format!("failed to build ML HTTP client: {e}")))?;

        let concurrency = config.max_concurrent_requests.max(1);

        Ok(Self {
            http,
            timeouts,
            config,
            semaphore: Arc::new(Semaphore::new(concurrency)),
            endpoints: Arc::new(Mutex::new(normalized)),
            rr_cursor: Arc::new(AtomicUsize::new(0)),
            space_models: Arc::new(RwLock::new(HashMap::new())),
            db,
        })
    }

    /// Pre-register or override the CLIP visual/text model names for an embedding space.
    pub async fn register_space_models(
        &self,
        space_id: EmbeddingSpaceId,
        visual_model: impl Into<String>,
        text_model: impl Into<String>,
    ) {
        let mut guard = self.space_models.write().await;
        guard.insert(
            space_id,
            SpaceModelPair {
                visual_model: visual_model.into(),
                text_model: text_model.into(),
            },
        );
    }

    async fn resolve_space_models(&self, space_id: EmbeddingSpaceId) -> SpaceModelPair {
        if let Some(pair) = self.space_models.read().await.get(&space_id).cloned() {
            return pair;
        }

        if let Some(ref db) = self.db {
            let rows: Result<Vec<(String, String)>, _> = sqlx::query_as(
                "SELECT task, model_name
                   FROM ai_models
                  WHERE embedding_space_id = $1 AND is_active = true
                    AND task IN ('clip_visual', 'clip_text')",
            )
            .bind(space_id.into_inner())
            .fetch_all(db.pool())
            .await;

            if let Ok(rows) = rows {
                let mut visual = None;
                let mut text = None;
                for (task, name) in rows {
                    match task.as_str() {
                        "clip_visual" => visual = Some(name),
                        "clip_text" => text = Some(name),
                        _ => {}
                    }
                }
                if visual.is_some() || text.is_some() {
                    let pair = SpaceModelPair {
                        visual_model: visual.unwrap_or_else(|| self.config.clip_model_name.clone()),
                        text_model: text.unwrap_or_else(|| self.config.clip_model_name.clone()),
                    };
                    self.space_models.write().await.insert(space_id, pair.clone());
                    return pair;
                }
            }
        }

        SpaceModelPair {
            visual_model: self.config.clip_model_name.clone(),
            text_model: self.config.clip_model_name.clone(),
        }
    }

    /// Select candidate endpoint indices that are currently closed or half-open (cooldown elapsed).
    async fn candidate_endpoints(&self) -> ApiResult<Vec<(usize, String)>> {
        let now = Instant::now();
        let mut guard = self.endpoints.lock().await;
        let len = guard.len();
        let start = self.rr_cursor.fetch_add(1, Ordering::Relaxed) % len;
        let mut candidates = Vec::with_capacity(len);

        for offset in 0..len {
            let idx = (start + offset) % len;
            let ep = &mut guard[idx];
            match ep.open_until {
                None => candidates.push((idx, ep.base_url.clone())),
                Some(until) if now >= until => {
                    // Half-open probe allowed once cooldown expires
                    candidates.push((idx, ep.base_url.clone()));
                }
                Some(_) => {}
            }
        }

        if candidates.is_empty() {
            return Err(ApiError::ServiceUnavailable(
                "all Immich ML endpoints are circuit-broken".into(),
            ));
        }
        Ok(candidates)
    }

    async fn record_success(&self, idx: usize) {
        let mut guard = self.endpoints.lock().await;
        if let Some(ep) = guard.get_mut(idx) {
            ep.consecutive_failures = 0;
            ep.open_until = None;
        }
    }

    async fn record_failure(&self, idx: usize) {
        let mut guard = self.endpoints.lock().await;
        if let Some(ep) = guard.get_mut(idx) {
            ep.consecutive_failures = ep.consecutive_failures.saturating_add(1);
            if ep.consecutive_failures >= self.config.circuit_breaker_threshold.max(1) {
                ep.open_until = Some(Instant::now() + self.config.circuit_breaker_cooldown);
                tracing::warn!(
                    url = %ep.base_url,
                    failures = ep.consecutive_failures,
                    "Immich ML circuit breaker opened"
                );
            }
        }
    }

    async fn predict_multipart(
        &self,
        entries_json: serde_json::Value,
        image_bytes: Option<&Bytes>,
        text_query: Option<&str>,
    ) -> ApiResult<serde_json::Value> {
        let permit = with_timeout(
            self.timeouts.ml_request(),
            "ml_concurrency_wait",
            async {
                self.semaphore
                    .acquire()
                    .await
                    .map_err(|_| ApiError::ServiceUnavailable("ML semaphore closed".into()))
            },
        )
        .await?;

        let _permit = permit;
        let candidates = self.candidate_endpoints().await?;
        let entries_str = serde_json::to_string(&entries_json)
            .map_err(|e| ApiError::Internal(format!("serialize ML entries: {e}")))?;

        let mut last_err: Option<ApiError> = None;

        for (idx, base_url) in candidates {
            let url = format!("{base_url}/predict");
            let mut form = Form::new().text("entries", entries_str.clone());
            if let Some(bytes) = image_bytes {
                let part = Part::bytes(bytes.to_vec())
                    .file_name("image.jpg")
                    .mime_str("application/octet-stream")
                    .map_err(|e| ApiError::Internal(format!("invalid multipart mime: {e}")))?;
                form = form.part("image", part);
            }
            if let Some(text) = text_query {
                form = form.text("text", text.to_string());
            }

            let req = self.http.post(&url).multipart(form);
            let call_res = with_timeout(self.timeouts.ml_request(), "ml_predict", async {
                let resp = req.send().await.map_err(|e| {
                    if e.is_timeout() {
                        ApiError::Timeout(format!("Immich ML request timed out: {e}"))
                    } else {
                        ApiError::ServiceUnavailable(format!("Immich ML request failed: {e}"))
                    }
                })?;

                let status = resp.status();
                if status.is_server_error() {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(ApiError::ServiceUnavailable(format!(
                        "Immich ML HTTP {status}: {body}"
                    )));
                }
                if !status.is_success() {
                    let body = resp.text().await.unwrap_or_default();
                    return Err(ApiError::BadRequest(format!(
                        "Immich ML HTTP {status}: {body}"
                    )));
                }

                resp.json::<serde_json::Value>()
                    .await
                    .map_err(|e| ApiError::Internal(format!("invalid ML JSON response: {e}")))
            })
            .await;

            match call_res {
                Ok(json) => {
                    self.record_success(idx).await;
                    return Ok(json);
                }
                Err(err) => {
                    let trips_breaker = matches!(
                        err,
                        ApiError::Timeout(_) | ApiError::ServiceUnavailable(_)
                    );
                    if trips_breaker {
                        self.record_failure(idx).await;
                        last_err = Some(err);
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(last_err.unwrap_or_else(|| {
            ApiError::ServiceUnavailable("all Immich ML endpoints failed".into())
        }))
    }
}

#[async_trait]
impl MlClient for ImmichMlHttpClient {
    async fn encode_image(
        &self,
        space_id: EmbeddingSpaceId,
        image_bytes: Bytes,
    ) -> ApiResult<Vec<f32>> {
        let models = self.resolve_space_models(space_id).await;
        let entries = serde_json::json!({
            "clip": {
                "visual": {
                    "modelName": models.visual_model
                }
            }
        });
        let resp = self
            .predict_multipart(entries, Some(&image_bytes), None)
            .await?;
        let clip_val = resp
            .get("clip")
            .ok_or(MlDecodeError::MissingTask("clip"))?;
        Ok(decode_embedding_value(clip_val)?)
    }

    async fn encode_text(&self, space_id: EmbeddingSpaceId, text: &str) -> ApiResult<Vec<f32>> {
        let models = self.resolve_space_models(space_id).await;
        let entries = serde_json::json!({
            "clip": {
                "textual": {
                    "modelName": models.text_model
                }
            }
        });
        let resp = self.predict_multipart(entries, None, Some(text)).await?;
        let clip_val = resp
            .get("clip")
            .ok_or(MlDecodeError::MissingTask("clip"))?;
        Ok(decode_embedding_value(clip_val)?)
    }

    async fn detect_faces(
        &self,
        image_bytes: Bytes,
        min_score: f32,
    ) -> ApiResult<Vec<DetectedFaceOutput>> {
        let entries = serde_json::json!({
            "facial-recognition": {
                "detection": {
                    "modelName": self.config.face_model_name,
                    "options": {
                        "minScore": min_score
                    }
                },
                "recognition": {
                    "modelName": self.config.face_model_name
                }
            }
        });
        let resp = self
            .predict_multipart(entries, Some(&image_bytes), None)
            .await?;

        let root_width = resp
            .get("imageWidth")
            .and_then(|v| v.as_i64())
            .unwrap_or(0) as i32;
        let root_height = resp
            .get("imageHeight")
            .and_then(|v| v.as_i64())
            .unwrap_or(0) as i32;

        let faces_val = resp
            .get("facial-recognition")
            .ok_or(MlDecodeError::MissingTask("facial-recognition"))?;

        let items: Vec<RawFaceItem> = serde_json::from_value(faces_val.clone())
            .map_err(|e| ApiError::Internal(format!("invalid facial-recognition payload: {e}")))?;

        let mut out = Vec::with_capacity(items.len());
        for item in items {
            let embedding = decode_embedding_value(&item.embedding)?;
            out.push(DetectedFaceOutput {
                x1: item.bounding_box.x1.round() as i32,
                y1: item.bounding_box.y1.round() as i32,
                x2: item.bounding_box.x2.round() as i32,
                y2: item.bounding_box.y2.round() as i32,
                image_width: item.image_width.map(|v| v.round() as i32).unwrap_or(root_width),
                image_height: item.image_height.map(|v| v.round() as i32).unwrap_or(root_height),
                score: item.score,
                embedding,
            });
        }
        Ok(out)
    }

    async fn extract_ocr(
        &self,
        image_bytes: Bytes,
        min_score: f32,
    ) -> ApiResult<Vec<OcrBoxOutput>> {
        let entries = serde_json::json!({
            "ocr": {
                "detection": {
                    "modelName": self.config.ocr_model_name,
                    "options": {
                        "minScore": min_score
                    }
                },
                "recognition": {
                    "modelName": self.config.ocr_model_name,
                    "options": {
                        "minScore": self.config.ocr_min_recognition_score
                    }
                }
            }
        });
        let resp = self
            .predict_multipart(entries, Some(&image_bytes), None)
            .await?;

        let ocr_val = resp
            .get("ocr")
            .ok_or(MlDecodeError::MissingTask("ocr"))?;

        if ocr_val.is_array() {
            let boxes: Vec<OcrBoxOutput> = serde_json::from_value(ocr_val.clone())
                .map_err(|e| ApiError::Internal(format!("invalid ocr array payload: {e}")))?;
            return Ok(boxes);
        }

        let col: RawOcrColumnar = serde_json::from_value(ocr_val.clone())
            .map_err(|e| ApiError::Internal(format!("invalid ocr columnar payload: {e}")))?;

        let n = col.text.len();
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let base = i * 8;
            if base + 7 >= col.r#box.len() {
                break;
            }
            out.push(OcrBoxOutput {
                x1: col.r#box[base],
                y1: col.r#box[base + 1],
                x2: col.r#box[base + 2],
                y2: col.r#box[base + 3],
                x3: col.r#box[base + 4],
                y3: col.r#box[base + 5],
                x4: col.r#box[base + 6],
                y4: col.r#box[base + 7],
                box_score: col.box_score.get(i).copied().unwrap_or(1.0),
                text_score: col.text_score.get(i).copied().unwrap_or(1.0),
                text: col.text[i].clone(),
                language: col.language.as_ref().and_then(|langs| langs.get(i).cloned()).flatten(),
            });
        }
        Ok(out)
    }

    async fn generate_caption(&self, image_bytes: Bytes) -> ApiResult<VlmCaptionOutput> {
        let entries = serde_json::json!({
            "vlm-caption": {
                "caption": {
                    "modelName": self.config.vlm_model_name
                }
            }
        });
        let resp = self
            .predict_multipart(entries, Some(&image_bytes), None)
            .await?;

        let cap_val = resp
            .get("vlm-caption")
            .or_else(|| resp.get("caption"))
            .ok_or(MlDecodeError::MissingTask("vlm-caption"))?;

        serde_json::from_value::<VlmCaptionOutput>(cap_val.clone())
            .map_err(|e| ApiError::Internal(format!("invalid vlm-caption payload: {e}")))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFaceBbox {
    x1: f64,
    y1: f64,
    x2: f64,
    y2: f64,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawFaceItem {
    bounding_box: RawFaceBbox,
    score: f32,
    embedding: serde_json::Value,
    image_width: Option<f64>,
    image_height: Option<f64>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawOcrColumnar {
    r#box: Vec<f32>,
    box_score: Vec<f32>,
    text_score: Vec<f32>,
    text: Vec<String>,
    language: Option<Vec<Option<String>>>,
}

fn decode_embedding_value(val: &serde_json::Value) -> Result<Vec<f32>, MlDecodeError> {
    if let Some(arr) = val.as_array() {
        let mut vec = Vec::with_capacity(arr.len());
        for item in arr {
            let f = item
                .as_f64()
                .ok_or_else(|| MlDecodeError::InvalidEmbedding("non-numeric element".into()))?
                as f32;
            if !f.is_finite() {
                return Err(MlDecodeError::InvalidEmbedding(
                    "non-finite embedding element".into(),
                ));
            }
            vec.push(f);
        }
        if vec.is_empty() {
            return Err(MlDecodeError::InvalidEmbedding("empty embedding".into()));
        }
        return Ok(vec);
    }

    if let Some(obj) = val.as_object()
        && let Some(inner) = obj.get("embedding")
    {
        return decode_embedding_value(inner);
    }

    if let Some(s) = val.as_str() {
        let trimmed = s.trim();
        if trimmed.starts_with('[') {
            let parsed: Vec<f32> = serde_json::from_str(trimmed).map_err(|e| {
                MlDecodeError::InvalidEmbedding(format!("invalid JSON string embedding: {e}"))
            })?;
            if parsed.is_empty() || parsed.iter().any(|x| !x.is_finite()) {
                return Err(MlDecodeError::InvalidEmbedding(
                    "invalid or empty string embedding".into(),
                ));
            }
            return Ok(parsed);
        }

        // Support base64-encoded little-endian float32 buffer
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(trimmed)
            .map_err(|e| MlDecodeError::InvalidEmbedding(format!("invalid base64: {e}")))?;
        if bytes.is_empty() || !bytes.len().is_multiple_of(4) {
            return Err(MlDecodeError::InvalidEmbedding(
                "base64 embedding byte length must be a non-zero multiple of 4".into(),
            ));
        }
        let mut out = Vec::with_capacity(bytes.len() / 4);
        for &chunk in bytes.as_chunks::<4>().0 {
            let f = f32::from_le_bytes(chunk);
            if !f.is_finite() {
                return Err(MlDecodeError::InvalidEmbedding(
                    "non-finite float in base64 embedding".into(),
                ));
            }
            out.push(f);
        }
        return Ok(out);
    }

    Err(MlDecodeError::InvalidEmbedding(
        "expected float array, JSON string, or base64 float32 buffer".into(),
    ))
}
