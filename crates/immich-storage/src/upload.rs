use crate::hashing::{
    format_repr_digest_sha256, parse_repr_digest_sha256, sha1_bytes, sha256_array, sha256_bytes,
};
use bytes::{Bytes, BytesMut};
use chrono::{DateTime, Duration, Utc};
use immich_config::ConfigHandle;
use immich_core::{
    ApiError, ApiResult, AssetId, AssetType, Clock, Job, QueueName, SharedLinkId, StorageBackend,
    StorageKey, UploadSessionId, UserId,
};
use immich_db::{advisory_xact_lock, uuid_lock_key, Db, JobQueue, LockNamespace};
use serde::{Deserialize, Serialize};
use sha1::{Digest as Sha1Digest, Sha1};
use sha2::Sha256;
use sqlx::Row;
use std::sync::Arc;
use uuid::Uuid;

const DEFAULT_UPLOAD_TTL_HOURS: i64 = 72;
const DEFAULT_PARTIAL_CLEANUP_HOURS: i64 = 72;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadProtocol {
    Rufh,
    Tus,
}

impl UploadProtocol {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Rufh => "rufh",
            Self::Tus => "tus",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "rufh" => Some(Self::Rufh),
            "tus" => Some(Self::Tus),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum UploadSessionStatus {
    Open,
    Completing,
    Completed,
    Aborted,
    Expired,
}

impl UploadSessionStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Completing => "completing",
            Self::Completed => "completed",
            Self::Aborted => "aborted",
            Self::Expired => "expired",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "open" => Some(Self::Open),
            "completing" => Some(Self::Completing),
            "completed" => Some(Self::Completed),
            "aborted" => Some(Self::Aborted),
            "expired" => Some(Self::Expired),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InitiateUploadRequest {
    pub original_file_name: String,
    pub mime_type: Option<String>,
    pub upload_length: i64,
    pub protocol: UploadProtocol,
    pub shared_link_id: Option<SharedLinkId>,
    pub expected_repr_digest: Option<String>,
    pub asset_type: Option<AssetType>,
    pub device_asset_id: Option<String>,
    pub device_id: Option<String>,
    pub file_created_at: Option<DateTime<Utc>>,
    pub file_modified_at: Option<DateTime<Utc>>,
    pub is_favorite: Option<bool>,
    pub duration_ms: Option<i32>,
    pub metadata_json: Option<serde_json::Value>,
    pub ttl: Option<Duration>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadSessionInfo {
    pub session_id: UploadSessionId,
    pub asset_id: AssetId,
    pub user_id: UserId,
    pub shared_link_id: Option<SharedLinkId>,
    pub protocol: UploadProtocol,
    pub original_file_name: String,
    pub mime_type: Option<String>,
    pub upload_length: i64,
    pub upload_offset: i64,
    pub reserved_quota_bytes: i64,
    pub storage_key: String,
    pub status: UploadSessionStatus,
    pub expires_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl UploadSessionInfo {
    /// Produce RUFH + optional TUS 1.0 compatibility HTTP response header pairs.
    pub fn response_headers(&self, include_tus: bool) -> Vec<(&'static str, String)> {
        let complete = if self.upload_offset == self.upload_length {
            "?1"
        } else {
            "?0"
        };
        let mut headers = vec![
            ("Upload-Offset", self.upload_offset.to_string()),
            ("Upload-Length", self.upload_length.to_string()),
            ("Upload-Complete", complete.to_string()),
            ("Upload-Draft-Interop-Version", "6".to_string()),
            ("Upload-Expires", self.expires_at.to_rfc3339()),
            ("Cache-Control", "no-store".to_string()),
        ];
        if include_tus || self.protocol == UploadProtocol::Tus {
            headers.push(("Tus-Resumable", "1.0.0".to_string()));
            headers.push(("Tus-Version", "1.0.0".to_string()));
            headers.push(("Tus-Extension", "creation,termination,checksum".to_string()));
        }
        headers
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompleteUploadResult {
    pub session_id: UploadSessionId,
    pub asset_id: AssetId,
    pub duplicate: bool,
    pub status: String,
    pub file_size_in_bytes: i64,
    pub checksum_sha1_hex: String,
    pub checksum_sha256_hex: String,
    pub repr_digest: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UploadCleanupStats {
    pub expired_sessions: u64,
    pub reclaimed_quota_bytes: i64,
    pub deleted_partial_assets: u64,
    pub deleted_chunks: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CompletionSnapshot {
    asset_id: Uuid,
    duplicate: bool,
    file_size_in_bytes: i64,
    checksum_sha1_hex: String,
    checksum_sha256_hex: String,
}

/// Resumable chunked upload service supporting IETF RUFH (primary) + TUS 1.0 headers,
/// upfront quota reservation, per-session advisory locking, SHA-256 / `Repr-Digest` verification,
/// SHA-1 per-user deduplication, idempotent completion, and 72h partial asset reclamation.
#[derive(Clone)]
pub struct ResumableUploadService {
    db: Db,
    storage: Arc<dyn StorageBackend>,
    jobs: JobQueue,
    clock: Arc<dyn Clock>,
    config: ConfigHandle,
}

impl ResumableUploadService {
    pub fn new(
        db: Db,
        storage: Arc<dyn StorageBackend>,
        jobs: JobQueue,
        clock: Arc<dyn Clock>,
        config: ConfigHandle,
    ) -> Self {
        Self {
            db,
            storage,
            jobs,
            clock,
            config,
        }
    }

    pub async fn initiate_upload(
        &self,
        user_id: UserId,
        req: InitiateUploadRequest,
    ) -> ApiResult<UploadSessionInfo> {
        if req.upload_length <= 0 {
            return Err(ApiError::BadRequest(
                "Upload-Length must be a positive integer".into(),
            ));
        }
        if req.original_file_name.trim().is_empty() {
            return Err(ApiError::BadRequest(
                "original_file_name must not be empty".into(),
            ));
        }
        if let Some(ref digest_hdr) = req.expected_repr_digest {
            parse_repr_digest_sha256(digest_hdr)?;
        }

        let now = self.clock.now();
        let max_ttl = Duration::hours(DEFAULT_UPLOAD_TTL_HOURS);
        let ttl = req
            .ttl
            .unwrap_or(max_ttl)
            .min(max_ttl);
        if ttl <= Duration::zero() {
            return Err(ApiError::BadRequest("upload TTL must be positive".into()));
        }
        let expires_at = now + ttl;

        let asset_type = req
            .asset_type
            .unwrap_or_else(|| infer_asset_type(req.mime_type.as_deref(), &req.original_file_name));

        let session_id = UploadSessionId::new();
        let asset_id = AssetId::new();
        // Storage key derived strictly from session ID and user ID (never client filename).
        let storage_key = StorageKey::parse(&format!("upload/{user_id}/{session_id}"))?;
        let placeholder_sha1 = sha1_bytes(format!("partial:{session_id}").as_bytes());
        let metadata_json = req
            .metadata_json
            .unwrap_or_else(|| serde_json::json!({}));

        let mut tx = self.db.begin().await?;

        // Enforce per-shared-link open session cap under advisory lock
        if let Some(sl_id) = req.shared_link_id {
            advisory_xact_lock(
                &mut tx,
                LockNamespace::UploadSession,
                uuid_lock_key(sl_id.into_inner()),
            )
            .await?;

            let open_count: i64 = sqlx::query_scalar(
                "SELECT COUNT(*)
                   FROM upload_sessions
                  WHERE shared_link_id = $1
                    AND status = 'open'
                    AND expires_at > $2",
            )
            .bind(sl_id.into_inner())
            .bind(now)
            .fetch_one(tx.as_conn())
            .await?;

            let max_open = self.config.app.rate_limits.shared_link_max_open_uploads;
            if open_count >= max_open {
                return Err(ApiError::TooManyRequests(format!(
                    "shared link open upload session limit ({max_open}) reached"
                )));
            }
        }

        // Lock user row and reserve quota up front
        let user_row = sqlx::query(
            "SELECT quota_size_in_bytes, quota_usage_in_bytes, status
               FROM users
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(user_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("user not found: {user_id}")))?;

        let user_status: String = user_row.get("status");
        if user_status != "active" {
            return Err(ApiError::Forbidden("user account is not active".into()));
        }

        let quota_limit: Option<i64> = user_row.get("quota_size_in_bytes");
        let quota_usage: i64 = user_row.get("quota_usage_in_bytes");
        if let Some(limit) = quota_limit
            && quota_usage.saturating_add(req.upload_length) > limit
        {
            return Err(ApiError::PayloadTooLarge(format!(
                "user storage quota exceeded ({quota_usage} + {} > {limit})",
                req.upload_length
            )));
        }

        sqlx::query(
            "UPDATE users
                SET quota_usage_in_bytes = quota_usage_in_bytes + $2
              WHERE id = $1",
        )
        .bind(user_id.into_inner())
        .bind(req.upload_length)
        .execute(tx.as_conn())
        .await?;

        let file_created_at = req.file_created_at.unwrap_or(now);
        let file_modified_at = req.file_modified_at.unwrap_or(now);
        let device_asset_id = req.device_asset_id.unwrap_or_default();
        let device_id = req.device_id.unwrap_or_default();
        let is_favorite = req.is_favorite.unwrap_or(false);

        sqlx::query(
            "INSERT INTO assets (
                id, owner_id, type, status, visibility,
                original_path, original_file_name, storage_backend,
                device_asset_id, device_id, checksum_sha1,
                file_size_in_bytes, is_favorite, duration_ms,
                file_created_at, file_modified_at, local_date_time, created_at
             ) VALUES (
                $1, $2, $3, 'partial', 'hidden',
                $4, $5, $6,
                $7, $8, $9,
                0, $10, $11,
                $12, $13, $12, $14
             )",
        )
        .bind(asset_id.into_inner())
        .bind(user_id.into_inner())
        .bind(asset_type.as_str())
        .bind(storage_key.as_str())
        .bind(&req.original_file_name)
        .bind(self.storage.backend_name())
        .bind(&device_asset_id)
        .bind(&device_id)
        .bind(&placeholder_sha1)
        .bind(is_favorite)
        .bind(req.duration_ms)
        .bind(file_created_at)
        .bind(file_modified_at)
        .bind(now)
        .execute(tx.as_conn())
        .await?;

        let session_row = sqlx::query(
            "INSERT INTO upload_sessions (
                id, user_id, asset_id, shared_link_id, protocol,
                original_file_name, mime_type, upload_length, upload_offset,
                reserved_quota_bytes, expected_repr_digest, storage_key,
                metadata_json, status, expires_at, created_at, updated_at
             ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, 0,
                $8, $9, $10,
                $11, 'open', $12, $13, $13
             )
             RETURNING created_at, updated_at",
        )
        .bind(session_id.into_inner())
        .bind(user_id.into_inner())
        .bind(asset_id.into_inner())
        .bind(req.shared_link_id.map(|id| id.into_inner()))
        .bind(req.protocol.as_str())
        .bind(&req.original_file_name)
        .bind(&req.mime_type)
        .bind(req.upload_length)
        .bind(&req.expected_repr_digest)
        .bind(storage_key.as_str())
        .bind(&metadata_json)
        .bind(expires_at)
        .bind(now)
        .fetch_one(tx.as_conn())
        .await?;

        let created_at: DateTime<Utc> = session_row.get("created_at");
        let updated_at: DateTime<Utc> = session_row.get("updated_at");

        tx.commit().await?;

        Ok(UploadSessionInfo {
            session_id,
            asset_id,
            user_id,
            shared_link_id: req.shared_link_id,
            protocol: req.protocol,
            original_file_name: req.original_file_name,
            mime_type: req.mime_type,
            upload_length: req.upload_length,
            upload_offset: 0,
            reserved_quota_bytes: req.upload_length,
            storage_key: storage_key.as_str().to_string(),
            status: UploadSessionStatus::Open,
            expires_at,
            created_at,
            updated_at,
        })
    }

    pub async fn append_chunk(
        &self,
        session_id: UploadSessionId,
        user_id: UserId,
        expected_offset: i64,
        chunk_data: Bytes,
        expected_sha256: Option<[u8; 32]>,
        repr_digest_header: Option<&str>,
    ) -> ApiResult<UploadSessionInfo> {
        if chunk_data.is_empty() {
            return Err(ApiError::BadRequest("chunk payload must not be empty".into()));
        }
        let chunk_len_i64 = i64::try_from(chunk_data.len())
            .map_err(|_| ApiError::PayloadTooLarge("chunk exceeds i64 size".into()))?;
        let chunk_len_i32 = i32::try_from(chunk_data.len())
            .map_err(|_| ApiError::PayloadTooLarge("chunk exceeds max single-chunk size".into()))?;

        let actual_sha256 = sha256_array(&chunk_data);
        if let Some(expected) = expected_sha256
            && actual_sha256 != expected
        {
            return Err(ApiError::BadRequest("chunk SHA-256 digest mismatch".into()));
        }
        if let Some(hdr) = repr_digest_header {
            let expected = parse_repr_digest_sha256(hdr)?;
            if actual_sha256 != expected {
                return Err(ApiError::BadRequest(
                    "chunk Repr-Digest sha-256 mismatch".into(),
                ));
            }
        }

        let now = self.clock.now();
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::UploadSession,
            uuid_lock_key(session_id.into_inner()),
        )
        .await?;

        let row = sqlx::query(
            "SELECT user_id, asset_id, shared_link_id, protocol, original_file_name, mime_type,
                    upload_length, upload_offset, reserved_quota_bytes, storage_key, status,
                    expires_at, created_at, updated_at
               FROM upload_sessions
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(session_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upload session not found: {session_id}")))?;

        let row_user_id = UserId::from_uuid(row.get("user_id"));
        if row_user_id != user_id {
            return Err(ApiError::Forbidden(
                "upload session belongs to a different user".into(),
            ));
        }

        let status_str: String = row.get("status");
        if status_str != "open" {
            return Err(ApiError::Conflict(format!(
                "upload session is {status_str}, cannot append chunk"
            )));
        }

        let expires_at: DateTime<Utc> = row.get("expires_at");
        if expires_at <= now {
            return Err(ApiError::Conflict("upload session has expired".into()));
        }

        let current_offset: i64 = row.get("upload_offset");
        let upload_length: i64 = row.get("upload_length");
        if expected_offset != current_offset {
            return Err(ApiError::Conflict(format!(
                "Upload-Offset mismatch: expected {current_offset}, got {expected_offset}"
            )));
        }
        if current_offset.saturating_add(chunk_len_i64) > upload_length {
            return Err(ApiError::PayloadTooLarge(format!(
                "chunk exceeds Upload-Length ({} + {chunk_len_i64} > {upload_length})",
                current_offset
            )));
        }

        let next_index: i32 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(chunk_index) + 1, 0)
               FROM upload_chunks
              WHERE session_id = $1",
        )
        .bind(session_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        let chunk_key = chunk_storage_key(user_id, session_id, next_index)?;
        let meta = self.storage.put_bytes(&chunk_key, chunk_data).await?;

        sqlx::query(
            "INSERT INTO upload_chunks (session_id, chunk_index, byte_offset, byte_length, sha256, etag)
             VALUES ($1, $2, $3, $4, $5, $6)",
        )
        .bind(session_id.into_inner())
        .bind(next_index)
        .bind(current_offset)
        .bind(chunk_len_i32)
        .bind(actual_sha256.as_slice())
        .bind(meta.sha256.as_deref().map(hex::encode))
        .execute(tx.as_conn())
        .await?;

        let new_offset = current_offset + chunk_len_i64;
        let updated_row = sqlx::query(
            "UPDATE upload_sessions
                SET upload_offset = $2,
                    updated_at = clock_timestamp()
              WHERE id = $1
             RETURNING updated_at",
        )
        .bind(session_id.into_inner())
        .bind(new_offset)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;

        Ok(UploadSessionInfo {
            session_id,
            asset_id: AssetId::from_uuid(row.get("asset_id")),
            user_id,
            shared_link_id: row
                .get::<Option<Uuid>, _>("shared_link_id")
                .map(SharedLinkId::from_uuid),
            protocol: UploadProtocol::from_str_opt(row.get("protocol"))
                .unwrap_or(UploadProtocol::Rufh),
            original_file_name: row.get("original_file_name"),
            mime_type: row.get("mime_type"),
            upload_length,
            upload_offset: new_offset,
            reserved_quota_bytes: row.get("reserved_quota_bytes"),
            storage_key: row.get("storage_key"),
            status: UploadSessionStatus::Open,
            expires_at,
            created_at: row.get("created_at"),
            updated_at: updated_row.get("updated_at"),
        })
    }

    pub async fn head_upload(
        &self,
        session_id: UploadSessionId,
        user_id: UserId,
    ) -> ApiResult<UploadSessionInfo> {
        let row = sqlx::query(
            "SELECT user_id, asset_id, shared_link_id, protocol, original_file_name, mime_type,
                    upload_length, upload_offset, reserved_quota_bytes, storage_key, status,
                    expires_at, created_at, updated_at
               FROM upload_sessions
              WHERE id = $1",
        )
        .bind(session_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upload session not found: {session_id}")))?;

        let row_user_id = UserId::from_uuid(row.get("user_id"));
        if row_user_id != user_id {
            return Err(ApiError::Forbidden(
                "upload session belongs to a different user".into(),
            ));
        }

        let status_str: String = row.get("status");
        let status = UploadSessionStatus::from_str_opt(&status_str)
            .ok_or_else(|| ApiError::Internal(format!("unknown upload status: {status_str}")))?;

        Ok(UploadSessionInfo {
            session_id,
            asset_id: AssetId::from_uuid(row.get("asset_id")),
            user_id,
            shared_link_id: row
                .get::<Option<Uuid>, _>("shared_link_id")
                .map(SharedLinkId::from_uuid),
            protocol: UploadProtocol::from_str_opt(row.get("protocol"))
                .unwrap_or(UploadProtocol::Rufh),
            original_file_name: row.get("original_file_name"),
            mime_type: row.get("mime_type"),
            upload_length: row.get("upload_length"),
            upload_offset: row.get("upload_offset"),
            reserved_quota_bytes: row.get("reserved_quota_bytes"),
            storage_key: row.get("storage_key"),
            status,
            expires_at: row.get("expires_at"),
            created_at: row.get("created_at"),
            updated_at: row.get("updated_at"),
        })
    }

    /// Idempotent upload completion:
    /// verifies `upload_offset == upload_length`, reassembles chunks into the final storage key,
    /// computes SHA-1 + SHA-256, checks per-user SHA-1 deduplication (refunding quota if duplicate),
    /// promotes `assets.status = 'active'` (adjusting quota delta), marks session `completed`,
    /// enqueues `ExtractMetadata` + `GenerateThumbnails` transactionally, and cleans up temp chunks.
    pub async fn complete_upload(
        &self,
        session_id: UploadSessionId,
        user_id: UserId,
    ) -> ApiResult<CompleteUploadResult> {
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::UploadSession,
            uuid_lock_key(session_id.into_inner()),
        )
        .await?;

        let row = sqlx::query(
            "SELECT user_id, asset_id, upload_length, upload_offset, reserved_quota_bytes,
                    expected_repr_digest, storage_key, metadata_json, status
               FROM upload_sessions
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(session_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upload session not found: {session_id}")))?;

        let row_user_id = UserId::from_uuid(row.get("user_id"));
        if row_user_id != user_id {
            return Err(ApiError::Forbidden(
                "upload session belongs to a different user".into(),
            ));
        }

        let status_str: String = row.get("status");
        let asset_id = AssetId::from_uuid(row.get("asset_id"));
        let upload_length: i64 = row.get("upload_length");
        let upload_offset: i64 = row.get("upload_offset");
        let reserved_quota: i64 = row.get("reserved_quota_bytes");
        let expected_repr_digest: Option<String> = row.get("expected_repr_digest");
        let storage_key_str: String = row.get("storage_key");
        let metadata_json: serde_json::Value = row.get("metadata_json");

        // Idempotent return if already completed
        if status_str == "completed" {
            if let Some(snap_val) = metadata_json.get("_completion")
                && let Ok(snap) = serde_json::from_value::<CompletionSnapshot>(snap_val.clone())
            {
                let sha256_bytes = hex::decode(&snap.checksum_sha256_hex).unwrap_or_default();
                return Ok(CompleteUploadResult {
                    session_id,
                    asset_id: AssetId::from_uuid(snap.asset_id),
                    duplicate: snap.duplicate,
                    status: if snap.duplicate {
                        "duplicate".to_string()
                    } else {
                        "created".to_string()
                    },
                    file_size_in_bytes: snap.file_size_in_bytes,
                    checksum_sha1_hex: snap.checksum_sha1_hex,
                    checksum_sha256_hex: snap.checksum_sha256_hex,
                    repr_digest: format_repr_digest_sha256(&sha256_bytes),
                });
            }
            return Ok(CompleteUploadResult {
                session_id,
                asset_id,
                duplicate: false,
                status: "created".to_string(),
                file_size_in_bytes: upload_length,
                checksum_sha1_hex: String::new(),
                checksum_sha256_hex: String::new(),
                repr_digest: String::new(),
            });
        }

        if status_str != "open" {
            return Err(ApiError::Conflict(format!(
                "upload session is {status_str}, cannot complete"
            )));
        }
        if upload_offset != upload_length {
            return Err(ApiError::Conflict(format!(
                "upload incomplete: {upload_offset} of {upload_length} bytes received"
            )));
        }

        let chunk_rows = sqlx::query(
            "SELECT chunk_index, byte_offset, byte_length, sha256
               FROM upload_chunks
              WHERE session_id = $1
              ORDER BY chunk_index ASC",
        )
        .bind(session_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        let mut running_offset = 0i64;
        let mut chunk_keys = Vec::with_capacity(chunk_rows.len());
        let capacity = usize::try_from(upload_length)
            .map_err(|_| ApiError::PayloadTooLarge("upload size exceeds addressable memory".into()))?;
        let mut assembled = BytesMut::with_capacity(capacity);
        let mut sha1_hasher = Sha1::new();
        let mut sha256_hasher = Sha256::new();

        for ch in &chunk_rows {
            let chunk_index: i32 = ch.get("chunk_index");
            let byte_offset: i64 = ch.get("byte_offset");
            let byte_length: i32 = ch.get("byte_length");
            let expected_chunk_sha256: Vec<u8> = ch.get("sha256");

            if byte_offset != running_offset {
                return Err(ApiError::Internal(format!(
                    "non-contiguous chunk {chunk_index}: expected offset {running_offset}, got {byte_offset}"
                )));
            }
            let key = chunk_storage_key(user_id, session_id, chunk_index)?;
            let chunk_bytes = self.storage.get_bytes(&key).await?;
            if chunk_bytes.len() != byte_length as usize {
                return Err(ApiError::Internal(format!(
                    "chunk {chunk_index} size mismatch: expected {byte_length}, got {}",
                    chunk_bytes.len()
                )));
            }
            let actual_chunk_sha256 = sha256_bytes(&chunk_bytes);
            if actual_chunk_sha256 != expected_chunk_sha256 {
                return Err(ApiError::Internal(format!(
                    "chunk {chunk_index} stored checksum mismatch"
                )));
            }

            sha1_hasher.update(&chunk_bytes);
            sha256_hasher.update(&chunk_bytes);
            assembled.extend_from_slice(&chunk_bytes);
            chunk_keys.push(key);
            running_offset += i64::from(byte_length);
        }

        if running_offset != upload_length {
            return Err(ApiError::Conflict(format!(
                "reassembled chunk bytes {running_offset} != Upload-Length {upload_length}"
            )));
        }

        let checksum_sha1 = sha1_hasher.finalize().to_vec();
        let checksum_sha256 = sha256_hasher.finalize().to_vec();
        let checksum_sha1_hex = hex::encode(&checksum_sha1);
        let checksum_sha256_hex = hex::encode(&checksum_sha256);
        let repr_digest = format_repr_digest_sha256(&checksum_sha256);

        if let Some(ref expected_hdr) = expected_repr_digest {
            let expected = parse_repr_digest_sha256(expected_hdr)?;
            if checksum_sha256.as_slice() != expected {
                return Err(ApiError::BadRequest(
                    "full upload Repr-Digest sha-256 mismatch".into(),
                ));
            }
        }

        // Per-user SHA-1 deduplication (excluding self and deleted assets)
        let existing_dup: Option<Uuid> = sqlx::query_scalar(
            "SELECT id
               FROM assets
              WHERE owner_id = $1
                AND checksum_sha1 = $2
                AND library_id IS NULL
                AND status <> 'deleted'
                AND id <> $3
              LIMIT 1",
        )
        .bind(user_id.into_inner())
        .bind(&checksum_sha1)
        .bind(asset_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        if let Some(dup_id) = existing_dup {
            // Refund reserved quota and retire partial asset
            if reserved_quota > 0 {
                sqlx::query(
                    "UPDATE users
                        SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                      WHERE id = $1",
                )
                .bind(user_id.into_inner())
                .bind(reserved_quota)
                .execute(tx.as_conn())
                .await?;
            }

            sqlx::query(
                "UPDATE assets
                    SET status = 'deleted',
                        deleted_at = clock_timestamp()
                  WHERE id = $1",
            )
            .bind(asset_id.into_inner())
            .execute(tx.as_conn())
            .await?;

            let snap = CompletionSnapshot {
                asset_id: dup_id,
                duplicate: true,
                file_size_in_bytes: upload_length,
                checksum_sha1_hex: checksum_sha1_hex.clone(),
                checksum_sha256_hex: checksum_sha256_hex.clone(),
            };
            let snap_json = serde_json::to_value(&snap)
                .map_err(|e| ApiError::Internal(format!("serialize completion snapshot: {e}")))?;

            sqlx::query(
                "UPDATE upload_sessions
                    SET status = 'completed',
                        reserved_quota_bytes = 0,
                        metadata_json = jsonb_set(metadata_json, '{_completion}', $2, true),
                        updated_at = clock_timestamp()
                  WHERE id = $1",
            )
            .bind(session_id.into_inner())
            .bind(snap_json)
            .execute(tx.as_conn())
            .await?;

            tx.commit().await?;

            // Clean up temp chunks after DB commit
            for key in &chunk_keys {
                let _ = self.storage.delete(key).await;
            }

            return Ok(CompleteUploadResult {
                session_id,
                asset_id: AssetId::from_uuid(dup_id),
                duplicate: true,
                status: "duplicate".to_string(),
                file_size_in_bytes: upload_length,
                checksum_sha1_hex,
                checksum_sha256_hex,
                repr_digest,
            });
        }

        // Persist reassembled final object
        let final_key = StorageKey::parse(&storage_key_str)?;
        self.storage.put_bytes(&final_key, assembled.freeze()).await?;

        // Reconcile quota delta (in case reserved != actual)
        let quota_delta = upload_length - reserved_quota;
        if quota_delta != 0 {
            sqlx::query(
                "UPDATE users
                    SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes + $2)
                  WHERE id = $1",
            )
            .bind(user_id.into_inner())
            .bind(quota_delta)
            .execute(tx.as_conn())
            .await?;
        }

        sqlx::query(
            "UPDATE assets
                SET status = 'active',
                    visibility = 'timeline',
                    checksum_sha1 = $2,
                    checksum_sha256 = $3,
                    file_size_in_bytes = $4
              WHERE id = $1",
        )
        .bind(asset_id.into_inner())
        .bind(&checksum_sha1)
        .bind(&checksum_sha256)
        .bind(upload_length)
        .execute(tx.as_conn())
        .await?;

        sqlx::query(
            "INSERT INTO asset_exif (asset_id, file_size_in_bytes)
             VALUES ($1, $2)
             ON CONFLICT (asset_id) DO UPDATE SET file_size_in_bytes = EXCLUDED.file_size_in_bytes",
        )
        .bind(asset_id.into_inner())
        .bind(upload_length)
        .execute(tx.as_conn())
        .await?;

        let snap = CompletionSnapshot {
            asset_id: asset_id.into_inner(),
            duplicate: false,
            file_size_in_bytes: upload_length,
            checksum_sha1_hex: checksum_sha1_hex.clone(),
            checksum_sha256_hex: checksum_sha256_hex.clone(),
        };
        let snap_json = serde_json::to_value(&snap)
            .map_err(|e| ApiError::Internal(format!("serialize completion snapshot: {e}")))?;

        sqlx::query(
            "UPDATE upload_sessions
                SET status = 'completed',
                    metadata_json = jsonb_set(metadata_json, '{_completion}', $2, true),
                    updated_at = clock_timestamp()
              WHERE id = $1",
        )
        .bind(session_id.into_inner())
        .bind(snap_json)
        .execute(tx.as_conn())
        .await?;

        // Enqueue ExtractMetadata + GenerateThumbnails transactionally
        self.jobs
            .enqueue(
                &mut tx,
                &Job::ExtractMetadata {
                    asset_id,
                    force: false,
                },
                0,
                None,
            )
            .await?;
        self.jobs
            .enqueue(
                &mut tx,
                &Job::GenerateThumbnails {
                    asset_id,
                    force: false,
                },
                0,
                None,
            )
            .await?;

        tx.commit().await?;

        self.jobs
            .notify_coalesced(QueueName::MetadataExtraction.as_str())
            .await;
        self.jobs
            .notify_coalesced(QueueName::ThumbnailGeneration.as_str())
            .await;

        // Best-effort cleanup of temp chunks after commit
        for key in &chunk_keys {
            let _ = self.storage.delete(key).await;
        }

        Ok(CompleteUploadResult {
            session_id,
            asset_id,
            duplicate: false,
            status: "created".to_string(),
            file_size_in_bytes: upload_length,
            checksum_sha1_hex,
            checksum_sha256_hex,
            repr_digest,
        })
    }

    pub async fn abort_upload(
        &self,
        session_id: UploadSessionId,
        user_id: UserId,
    ) -> ApiResult<()> {
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::UploadSession,
            uuid_lock_key(session_id.into_inner()),
        )
        .await?;

        let row = sqlx::query(
            "SELECT user_id, asset_id, reserved_quota_bytes, storage_key, status
               FROM upload_sessions
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(session_id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("upload session not found: {session_id}")))?;

        let row_user_id = UserId::from_uuid(row.get("user_id"));
        if row_user_id != user_id {
            return Err(ApiError::Forbidden(
                "upload session belongs to a different user".into(),
            ));
        }

        let status: String = row.get("status");
        if status == "completed" {
            return Err(ApiError::Conflict(
                "cannot abort a completed upload session".into(),
            ));
        }
        if status == "aborted" || status == "expired" {
            return Ok(());
        }

        let asset_id = AssetId::from_uuid(row.get("asset_id"));
        let reserved_quota: i64 = row.get("reserved_quota_bytes");
        let storage_key_str: String = row.get("storage_key");

        let chunk_indices: Vec<i32> = sqlx::query_scalar(
            "SELECT chunk_index FROM upload_chunks WHERE session_id = $1",
        )
        .bind(session_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        if reserved_quota > 0 {
            sqlx::query(
                "UPDATE users
                    SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                  WHERE id = $1",
            )
            .bind(user_id.into_inner())
            .bind(reserved_quota)
            .execute(tx.as_conn())
            .await?;
        }

        sqlx::query(
            "UPDATE upload_sessions
                SET status = 'aborted',
                    reserved_quota_bytes = 0,
                    updated_at = clock_timestamp()
              WHERE id = $1",
        )
        .bind(session_id.into_inner())
        .execute(tx.as_conn())
        .await?;

        sqlx::query(
            "UPDATE assets
                SET status = 'deleted',
                    deleted_at = clock_timestamp()
              WHERE id = $1 AND status = 'partial'",
        )
        .bind(asset_id.into_inner())
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        for idx in chunk_indices {
            if let Ok(k) = chunk_storage_key(user_id, session_id, idx) {
                let _ = self.storage.delete(&k).await;
            }
        }
        if let Ok(final_k) = StorageKey::parse(&storage_key_str) {
            let _ = self.storage.delete(&final_k).await;
        }

        Ok(())
    }

    /// Reclaim reserved quota from expired upload sessions and delete `partial` assets
    /// older than `partial_max_age` (default 72 hours), cleaning up temporary chunks.
    pub async fn cleanup_expired_uploads(
        &self,
        partial_max_age: Option<Duration>,
    ) -> ApiResult<UploadCleanupStats> {
        let now = self.clock.now();
        let max_age = partial_max_age.unwrap_or_else(|| Duration::hours(DEFAULT_PARTIAL_CLEANUP_HOURS));
        let stale_cutoff = now - max_age;

        let mut stats = UploadCleanupStats::default();

        // 1) Expire open sessions past expires_at and refund their reserved quota
        let expired_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id
               FROM upload_sessions
              WHERE status = 'open'
                AND expires_at <= $1",
        )
        .bind(now)
        .fetch_all(self.db.pool())
        .await?;

        for sid in expired_ids {
            let mut tx = self.db.begin().await?;
            advisory_xact_lock(&mut tx, LockNamespace::UploadSession, uuid_lock_key(sid)).await?;

            let row = sqlx::query(
                "SELECT user_id, reserved_quota_bytes, status, expires_at
                   FROM upload_sessions
                  WHERE id = $1
                  FOR UPDATE",
            )
            .bind(sid)
            .fetch_optional(tx.as_conn())
            .await?;

            let Some(row) = row else {
                continue;
            };
            let status: String = row.get("status");
            let expires_at: DateTime<Utc> = row.get("expires_at");
            if status != "open" || expires_at > now {
                continue;
            }

            let uid = UserId::from_uuid(row.get("user_id"));
            let reserved: i64 = row.get("reserved_quota_bytes");

            let chunk_indices: Vec<i32> = sqlx::query_scalar(
                "SELECT chunk_index FROM upload_chunks WHERE session_id = $1",
            )
            .bind(sid)
            .fetch_all(tx.as_conn())
            .await?;

            if reserved > 0 {
                sqlx::query(
                    "UPDATE users
                        SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                      WHERE id = $1",
                )
                .bind(uid.into_inner())
                .bind(reserved)
                .execute(tx.as_conn())
                .await?;
            }

            sqlx::query(
                "UPDATE upload_sessions
                    SET status = 'expired',
                        reserved_quota_bytes = 0,
                        updated_at = clock_timestamp()
                  WHERE id = $1",
            )
            .bind(sid)
            .execute(tx.as_conn())
            .await?;

            tx.commit().await?;

            stats.expired_sessions += 1;
            stats.reclaimed_quota_bytes += reserved;

            let session_id = UploadSessionId::from_uuid(sid);
            for idx in chunk_indices {
                if let Ok(k) = chunk_storage_key(uid, session_id, idx) {
                    let _ = self.storage.delete(&k).await;
                    stats.deleted_chunks += 1;
                }
            }
        }

        // 2) Delete partial assets older than 72h (reclaiming any remaining quota first)
        let stale_assets = sqlx::query(
            "SELECT a.id AS asset_id, a.owner_id, a.original_path,
                    us.id AS session_id, us.reserved_quota_bytes
               FROM assets a
               LEFT JOIN upload_sessions us ON us.asset_id = a.id
              WHERE a.status = 'partial'
                AND a.created_at <= $1",
        )
        .bind(stale_cutoff)
        .fetch_all(self.db.pool())
        .await?;

        for row in stale_assets {
            let aid: Uuid = row.get("asset_id");
            let uid = UserId::from_uuid(row.get("owner_id"));
            let original_path: String = row.get("original_path");
            let session_id_opt: Option<Uuid> = row.get("session_id");

            let mut tx = self.db.begin().await?;
            if let Some(sid) = session_id_opt {
                advisory_xact_lock(&mut tx, LockNamespace::UploadSession, uuid_lock_key(sid))
                    .await?;
            }

            let mut chunk_indices = Vec::new();
            if let Some(sid) = session_id_opt {
                chunk_indices = sqlx::query_scalar(
                    "SELECT chunk_index FROM upload_chunks WHERE session_id = $1",
                )
                .bind(sid)
                .fetch_all(tx.as_conn())
                .await?;

                let reserved_now: Option<i64> = sqlx::query_scalar(
                    "SELECT reserved_quota_bytes FROM upload_sessions WHERE id = $1 FOR UPDATE",
                )
                .bind(sid)
                .fetch_optional(tx.as_conn())
                .await?;

                if let Some(reserved) = reserved_now.filter(|&r| r > 0) {
                    sqlx::query(
                        "UPDATE users
                            SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                          WHERE id = $1",
                    )
                    .bind(uid.into_inner())
                    .bind(reserved)
                    .execute(tx.as_conn())
                    .await?;
                    stats.reclaimed_quota_bytes += reserved;
                }
            }

            let del_res = sqlx::query(
                "DELETE FROM assets WHERE id = $1 AND status = 'partial'",
            )
            .bind(aid)
            .execute(tx.as_conn())
            .await?;

            tx.commit().await?;

            if del_res.rows_affected() > 0 {
                stats.deleted_partial_assets += del_res.rows_affected();
            }

            if let Some(sid) = session_id_opt {
                let session_id = UploadSessionId::from_uuid(sid);
                for idx in chunk_indices {
                    if let Ok(k) = chunk_storage_key(uid, session_id, idx) {
                        let _ = self.storage.delete(&k).await;
                        stats.deleted_chunks += 1;
                    }
                }
            }
            if let Ok(k) = StorageKey::parse(&original_path) {
                let _ = self.storage.delete(&k).await;
            }
        }

        Ok(stats)
    }
}

fn chunk_storage_key(
    user_id: UserId,
    session_id: UploadSessionId,
    chunk_index: i32,
) -> ApiResult<StorageKey> {
    StorageKey::parse(&format!("upload-chunks/{user_id}/{session_id}/{chunk_index:08}"))
}

fn infer_asset_type(mime_type: Option<&str>, file_name: &str) -> AssetType {
    let guessed = mime_type
        .map(str::to_string)
        .or_else(|| mime_guess::from_path(file_name).first().map(|m| m.to_string()));
    match guessed.as_deref() {
        Some(m) if m.starts_with("image/") => AssetType::Image,
        Some(m) if m.starts_with("video/") => AssetType::Video,
        Some(m) if m.starts_with("audio/") => AssetType::Audio,
        _ => AssetType::Other,
    }
}
