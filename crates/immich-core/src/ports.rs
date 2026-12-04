use crate::auth::Principal;
use crate::domain_enums::{AssetType, ResourceKind};
use crate::error::ApiResult;
use crate::generated_enums::Permission;
use crate::ids::{AssetId, EmbeddingSpaceId, LibraryId, UserId};
use crate::jobs::DomainEvent;
use async_trait::async_trait;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::ops::Range;
use utoipa::ToSchema;
use uuid::Uuid;

/// Validated relative storage key (never starts with '/', never contains '..' or null bytes).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize, ToSchema)]
#[serde(transparent)]
pub struct StorageKey(String);

impl StorageKey {
    pub fn parse(raw: &str) -> ApiResult<Self> {
        if raw.is_empty() || raw.starts_with('/') || raw.contains('\0') || raw.contains('\\') {
            return Err(crate::error::ApiError::BadRequest(format!("invalid storage key: {raw}")));
        }
        for seg in raw.split('/') {
            if seg.is_empty() || seg == "." || seg == ".." {
                return Err(crate::error::ApiError::BadRequest(format!("path traversal in storage key: {raw}")));
            }
        }
        Ok(Self(raw.to_string()))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredObjectMeta {
    pub key: StorageKey,
    pub size: u64,
    pub sha256: Option<Vec<u8>>,
    pub last_modified: Option<DateTime<Utc>>,
}

/// Object-safe storage abstraction implemented by LocalFS, S3 (`object_store`), and `MemoryStorage`.
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    fn backend_name(&self) -> &'static str;
    async fn put_bytes(&self, key: &StorageKey, data: Bytes) -> ApiResult<StoredObjectMeta>;
    async fn get_bytes(&self, key: &StorageKey) -> ApiResult<Bytes>;
    async fn get_range(&self, key: &StorageKey, range: Range<u64>) -> ApiResult<Bytes>;
    async fn head(&self, key: &StorageKey) -> ApiResult<Option<StoredObjectMeta>>;
    async fn delete(&self, key: &StorageKey) -> ApiResult<()>;
    async fn copy(&self, from: &StorageKey, to: &StorageKey) -> ApiResult<()>;
    async fn list_prefix(&self, prefix: &str) -> ApiResult<Vec<StoredObjectMeta>>;
}

/// Object-safe unified ReBAC access evaluator shared across all domain crates and API routes.
#[async_trait]
pub trait AccessEvaluator: Send + Sync + 'static {
    async fn allowed_ids(
        &self,
        principal: &Principal,
        kind: ResourceKind,
        permission: Permission,
        ids: &[Uuid],
    ) -> ApiResult<HashSet<Uuid>>;

    async fn check_access(
        &self,
        principal: &Principal,
        kind: ResourceKind,
        permission: Permission,
        id: Uuid,
    ) -> ApiResult<bool> {
        let allowed = self.allowed_ids(principal, kind, permission, &[id]).await?;
        Ok(allowed.contains(&id))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StagedUpload {
    pub storage_key: StorageKey,
    pub original_file_name: String,
    pub mime_type: Option<String>,
    pub asset_type: AssetType,
    pub file_size_in_bytes: i64,
    pub checksum_sha1: Vec<u8>,
    pub checksum_sha256: Vec<u8>,
    pub device_asset_id: String,
    pub device_id: String,
    pub file_created_at: DateTime<Utc>,
    pub file_modified_at: DateTime<Utc>,
    pub library_id: Option<LibraryId>,
    pub is_favorite: bool,
    pub duration_ms: Option<i32>,
    pub live_photo_video_id: Option<AssetId>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct IngestOutcome {
    pub id: AssetId,
    pub status: String, // "created" | "duplicate" | "replaced"
}

/// Object-safe asset ingest port used by single uploads, RUFH/TUS completion, and library scans.
#[async_trait]
pub trait AssetIngest: Send + Sync + 'static {
    async fn ingest(&self, principal: &Principal, staged: StagedUpload) -> ApiResult<IngestOutcome>;
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DetectedFaceOutput {
    pub x1: i32,
    pub y1: i32,
    pub x2: i32,
    pub y2: i32,
    pub image_width: i32,
    pub image_height: i32,
    pub score: f32,
    pub embedding: Vec<f32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct OcrBoxOutput {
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
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct VlmCaptionOutput {
    pub caption: String,
    pub detailed_description: String,
    pub scene_tags: Vec<String>,
    pub mood: Option<String>,
    pub aesthetic_score: Option<f32>,
}

/// Object-safe ML inference client port (Immich-ML v2 HTTP client or deterministic StubMlClient).
#[async_trait]
pub trait MlClient: Send + Sync + 'static {
    async fn encode_image(&self, space_id: EmbeddingSpaceId, image_bytes: Bytes) -> ApiResult<Vec<f32>>;
    async fn encode_text(&self, space_id: EmbeddingSpaceId, text: &str) -> ApiResult<Vec<f32>>;
    async fn detect_faces(&self, image_bytes: Bytes, min_score: f32) -> ApiResult<Vec<DetectedFaceOutput>>;
    async fn extract_ocr(&self, image_bytes: Bytes, min_score: f32) -> ApiResult<Vec<OcrBoxOutput>>;
    async fn generate_caption(&self, image_bytes: Bytes) -> ApiResult<VlmCaptionOutput>;
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReverseGeocodeResult {
    pub formatted_address: Option<String>,
    pub house_number: Option<String>,
    pub street: Option<String>,
    pub neighbourhood: Option<String>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub postcode: Option<String>,
    pub country: Option<String>,
    pub country_code: Option<String>,
    pub poi_id: Option<Uuid>,
    pub poi_name: Option<String>,
    pub poi_category: Option<String>,
    pub confidence: f32,
    pub dataset_version: Option<String>,
}

/// Object-safe Reverse Geocoding v2 resolver port.
#[async_trait]
pub trait GeoResolver: Send + Sync + 'static {
    async fn reverse_geocode(&self, lat: f64, lon: f64) -> ApiResult<Option<ReverseGeocodeResult>>;
}

/// Object-safe real-time hub (Socket.IO 4 in production, NoopRealtimeHub in tests).
#[async_trait]
pub trait RealtimeHub: Send + Sync + 'static {
    async fn emit_to_user(&self, user_id: UserId, event: &str, payload: serde_json::Value) -> ApiResult<()>;
    async fn broadcast(&self, event: &str, payload: serde_json::Value) -> ApiResult<()>;
}

/// Object-safe domain event publisher (drives Smart Album refresh, Workflows, and Socket.IO).
#[async_trait]
pub trait EventBus: Send + Sync + 'static {
    async fn publish(&self, event: DomainEvent) -> ApiResult<()>;
}

/// Optional read-only bridge to a legacy Immich PostgreSQL database when running in Strangler-Fig
/// overlay mode (`IMMICH_LEGACY_DATABASE_URL`). Allows instant zero-lag auth & asset read-through
/// immediately after logins or uploads handled by legacy Immich.
#[async_trait]
pub trait LegacyAuthBridge: Send + Sync + 'static {
    async fn sync_session_by_hash(&self, token_hash: &[u8]) -> ApiResult<bool>;
    async fn sync_api_key_by_hash(&self, key_hash: &[u8]) -> ApiResult<bool>;
    async fn sync_asset_by_id(&self, asset_id: AssetId) -> ApiResult<bool>;
}
