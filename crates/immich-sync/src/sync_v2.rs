use bytes::Bytes;
use chrono::{DateTime, Duration, TimeZone, Utc};
use immich_core::{
    ApiError, ApiResult, Clock, MemoryType, Principal, SessionId, SyncAckDto, SyncEntityType,
    SyncRequestType, SystemClock,
};
use immich_db::{read_user_changelog, safe_entity_update_watermark, Db, SyncChangelogEntry};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use uuid::Uuid;

const COMPLETE_EXTRA_ID: &str = "complete";
const MAX_SYNC_AGE_DAYS: i64 = 30;
const MAX_ACKS_PER_REQUEST: usize = 1000;

/// Canonical upstream Immich v3.4.2 Sync v2 streaming order.
pub const SYNC_TYPES_ORDER: &[SyncRequestType] = &[
    SyncRequestType::AuthUsersV1,
    SyncRequestType::AuthUsersV2,
    SyncRequestType::UsersV1,
    SyncRequestType::PartnersV1,
    SyncRequestType::AssetsV1,
    SyncRequestType::AssetsV2,
    SyncRequestType::StacksV1,
    SyncRequestType::PartnerAssetsV1,
    SyncRequestType::PartnerAssetsV2,
    SyncRequestType::PartnerStacksV1,
    SyncRequestType::AlbumAssetsV1,
    SyncRequestType::AlbumAssetsV2,
    SyncRequestType::AlbumsV1,
    SyncRequestType::AlbumsV2,
    SyncRequestType::AlbumUsersV1,
    SyncRequestType::AlbumToAssetsV1,
    SyncRequestType::AssetExifsV1,
    SyncRequestType::AlbumAssetExifsV1,
    SyncRequestType::AssetOcrV1,
    SyncRequestType::PartnerAssetExifsV1,
    SyncRequestType::MemoriesV1,
    SyncRequestType::MemoriesV2,
    SyncRequestType::MemoryToAssetsV1,
    SyncRequestType::MemoryToAssetsV2,
    SyncRequestType::PeopleV1,
    SyncRequestType::AssetFacesV1,
    SyncRequestType::AssetFacesV2,
    SyncRequestType::AssetFacesV3,
    SyncRequestType::UserMetadataV1,
    SyncRequestType::AssetMetadataV1,
    SyncRequestType::AssetEditsV1,
];

/// Parsed representation of an upstream Immich Sync v2 ack string: `type|updateId[|extraId]`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParsedAck {
    pub entity_type: SyncEntityType,
    pub update_id: String,
    pub extra_id: Option<String>,
}

impl ParsedAck {
    pub fn parse(raw: &str) -> ApiResult<Self> {
        let mut parts = raw.split('|');
        let raw_type = parts
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| ApiError::BadRequest(format!("invalid sync ack (missing type): {raw}")))?;
        let update_id = parts
            .next()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                ApiError::BadRequest(format!("invalid sync ack (missing updateId): {raw}"))
            })?;
        let extra_id = parts.next().map(ToOwned::to_owned);
        if parts.next().is_some() {
            return Err(ApiError::BadRequest(format!(
                "invalid sync ack (too many segments): {raw}"
            )));
        }
        if let Some(ref extra) = extra_id
            && extra.is_empty()
        {
            return Err(ApiError::BadRequest(format!(
                "invalid sync ack (empty extraId): {raw}"
            )));
        }
        let entity_type = SyncEntityType::from_str_opt(raw_type).ok_or_else(|| {
            ApiError::BadRequest(format!("invalid sync ack entity type: {raw_type}"))
        })?;
        Ok(Self {
            entity_type,
            update_id: update_id.to_string(),
            extra_id,
        })
    }

    pub fn format(&self) -> String {
        match &self.extra_id {
            Some(extra) => format!("{}|{}|{}", self.entity_type.as_str(), self.update_id, extra),
            None => format!("{}|{}", self.entity_type.as_str(), self.update_id),
        }
    }

    pub fn format_parts(
        entity_type: SyncEntityType,
        update_id: impl std::fmt::Display,
        extra_id: Option<&str>,
    ) -> String {
        match extra_id {
            Some(extra) => format!("{}|{}|{}", entity_type.as_str(), update_id, extra),
            None => format!("{}|{}", entity_type.as_str(), update_id),
        }
    }

    pub fn update_uuid(&self) -> Option<Uuid> {
        Uuid::parse_str(&self.update_id).ok()
    }

    pub fn is_backfill_complete(&self, create_id: Uuid) -> bool {
        self.update_id == create_id.to_string()
            && self.extra_id.as_deref() == Some(COMPLETE_EXTRA_ID)
    }

    pub fn backfill_start_id(&self, create_id: Uuid) -> Option<Uuid> {
        if self.update_id == create_id.to_string() {
            self.extra_id.as_deref().and_then(|s| Uuid::parse_str(s).ok())
        } else {
            None
        }
    }
}

/// Encode `(txid, seq)` into the `extraId` slot of `type|updateId|extraId`.
pub fn encode_changelog_cursor(txid: i64, seq: i64) -> String {
    format!("{txid}:{seq}")
}

/// Decode `(txid, seq)` from an `extraId` cursor (`"txid:seq"`).
pub fn decode_changelog_cursor(extra_id: &str) -> Option<(i64, i64)> {
    let (tx_str, seq_str) = extra_id.split_once(':')?;
    let txid = tx_str.parse::<i64>().ok()?;
    let seq = seq_str.parse::<i64>().ok()?;
    Some((txid, seq))
}

/// Single NDJSON line emitted by Sync v2 stream (`application/jsonlines+json`).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SyncStreamEvent {
    #[serde(rename = "type")]
    pub entity_type: SyncEntityType,
    pub data: serde_json::Value,
    pub ack: String,
}

impl SyncStreamEvent {
    pub fn new(
        entity_type: SyncEntityType,
        data: serde_json::Value,
        ack: impl Into<String>,
    ) -> Self {
        Self {
            entity_type,
            data,
            ack: ack.into(),
        }
    }

    pub fn to_ndjson_line(&self) -> ApiResult<Bytes> {
        let mut buf = serde_json::to_vec(self)
            .map_err(|e| ApiError::Internal(format!("failed to serialize sync event: {e}")))?;
        buf.push(b'\n');
        Ok(Bytes::from(buf))
    }
}

#[derive(Debug, Clone)]
struct CheckpointRecord {
    parsed: ParsedAck,
    updated_at: DateTime<Utc>,
}

/// Commit-order-safe Immich Sync v2 NDJSON Engine.
#[derive(Clone)]
pub struct SyncService {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl SyncService {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    /// Serialize events to individual NDJSON `Bytes` chunks (one line per event).
    pub fn serialize_ndjson_lines(events: &[SyncStreamEvent]) -> ApiResult<Vec<Bytes>> {
        events.iter().map(SyncStreamEvent::to_ndjson_line).collect()
    }

    /// Serialize events into a single NDJSON payload buffer.
    pub fn serialize_ndjson(events: &[SyncStreamEvent]) -> ApiResult<Bytes> {
        let mut out = Vec::with_capacity(events.len() * 256);
        for event in events {
            serde_json::to_writer(&mut out, event)
                .map_err(|e| ApiError::Internal(format!("failed to serialize sync event: {e}")))?;
            out.push(b'\n');
        }
        Ok(Bytes::from(out))
    }

    pub async fn get_acks(&self, session_id: SessionId) -> ApiResult<Vec<SyncAckDto>> {
        let rows = sqlx::query(
            "SELECT entity_type, ack
               FROM session_sync_checkpoints
              WHERE session_id = $1
              ORDER BY entity_type ASC",
        )
        .bind(session_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| SyncAckDto {
                entity_type: r.get("entity_type"),
                ack: r.get("ack"),
            })
            .collect())
    }

    pub async fn set_acks(&self, session_id: SessionId, acks: &[String]) -> ApiResult<()> {
        if acks.len() > MAX_ACKS_PER_REQUEST {
            return Err(ApiError::BadRequest(format!(
                "too many acks ({} > {MAX_ACKS_PER_REQUEST})",
                acks.len()
            )));
        }
        if acks.is_empty() {
            return Ok(());
        }

        let mut deduped: HashMap<SyncEntityType, String> = HashMap::new();
        let mut reset_requested = false;
        for raw in acks {
            let parsed = ParsedAck::parse(raw)?;
            if parsed.entity_type == SyncEntityType::SyncResetV1 {
                reset_requested = true;
                break;
            }
            deduped.insert(parsed.entity_type, parsed.format());
        }

        if reset_requested {
            self.reset_sync_progress(session_id).await?;
            return Ok(());
        }

        let mut tx = self.db.begin().await?;
        for (entity_type, ack) in deduped {
            sqlx::query(
                "INSERT INTO session_sync_checkpoints (session_id, entity_type, ack)
                 VALUES ($1, $2, $3)
                 ON CONFLICT (session_id, entity_type)
                 DO UPDATE SET ack = EXCLUDED.ack, is_pending_reset = false",
            )
            .bind(session_id.into_inner())
            .bind(entity_type.as_str())
            .bind(ack)
            .execute(tx.as_conn())
            .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_acks(
        &self,
        session_id: SessionId,
        types: Option<&[SyncEntityType]>,
    ) -> ApiResult<()> {
        match types {
            None => {
                sqlx::query("DELETE FROM session_sync_checkpoints WHERE session_id = $1")
                    .bind(session_id.into_inner())
                    .execute(self.db.pool())
                    .await?;
            }
            Some([]) => {}
            Some(list) => {
                let names: Vec<&'static str> = list.iter().map(SyncEntityType::as_str).collect();
                sqlx::query(
                    "DELETE FROM session_sync_checkpoints
                      WHERE session_id = $1 AND entity_type = ANY($2)",
                )
                .bind(session_id.into_inner())
                .bind(&names)
                .execute(self.db.pool())
                .await?;
            }
        }
        Ok(())
    }

    pub async fn reset_sync_progress(&self, session_id: SessionId) -> ApiResult<()> {
        let mut tx = self.db.begin().await?;
        sqlx::query("DELETE FROM session_sync_checkpoints WHERE session_id = $1")
            .bind(session_id.into_inner())
            .execute(tx.as_conn())
            .await?;
        sqlx::query("UPDATE sessions SET is_pending_sync_reset = false WHERE id = $1")
            .bind(session_id.into_inner())
            .execute(tx.as_conn())
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn stream_sync_events(
        &self,
        principal: &Principal,
        request_types: &[SyncRequestType],
        limit: usize,
    ) -> ApiResult<Vec<SyncStreamEvent>> {
        self.stream_sync_events_with_reset(principal, request_types, limit, false)
            .await
    }

    pub async fn stream_sync_events_with_reset(
        &self,
        principal: &Principal,
        request_types: &[SyncRequestType],
        limit: usize,
        reset: bool,
    ) -> ApiResult<Vec<SyncStreamEvent>> {
        let session = principal.session.as_ref().ok_or_else(|| {
            ApiError::Forbidden("Sync endpoints require an authenticated session".into())
        })?;
        if principal.is_shared_link() || principal.api_key.is_some() {
            return Err(ApiError::Forbidden(
                "Sync endpoints cannot be used with API keys or shared links".into(),
            ));
        }

        // Validate deprecated request types immediately just like upstream.
        for req in request_types {
            match req {
                SyncRequestType::AssetsV1 => {
                    return Err(ApiError::BadRequest(
                        "SyncRequestType.AssetsV1 is deprecated, use SyncRequestType.AssetsV2 instead".into(),
                    ));
                }
                SyncRequestType::AssetFacesV1 => {
                    return Err(ApiError::BadRequest(
                        "SyncRequestType.AssetFacesV1 is deprecated, use SyncRequestType.AssetFacesV3 instead".into(),
                    ));
                }
                SyncRequestType::PartnerAssetsV1 => {
                    return Err(ApiError::BadRequest(
                        "SyncRequestType.PartnerAssetsV1 is deprecated, use SyncRequestType.PartnerAssetsV2 instead".into(),
                    ));
                }
                SyncRequestType::AlbumAssetsV1 => {
                    return Err(ApiError::BadRequest(
                        "SyncRequestType.AlbumAssetsV1 is deprecated, use SyncRequestType.AlbumAssetsV2 instead".into(),
                    ));
                }
                _ => {}
            }
        }

        let session_id = session.id;
        let now = self.clock.now();

        if reset {
            self.reset_sync_progress(session_id).await?;
        }

        let db_pending_reset: Option<bool> = sqlx::query_scalar(
            "SELECT is_pending_sync_reset FROM sessions WHERE id = $1",
        )
        .bind(session_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let is_pending_reset = session.is_pending_sync_reset || db_pending_reset.unwrap_or(false);
        if is_pending_reset {
            self.reset_sync_progress(session_id).await?;
            return Ok(vec![SyncStreamEvent::new(
                SyncEntityType::SyncResetV1,
                serde_json::json!({}),
                ParsedAck::format_parts(SyncEntityType::SyncResetV1, "reset", None),
            )]);
        }

        let checkpoints = self.load_checkpoints(session_id).await?;
        if self.needs_30_day_reset(&checkpoints, now) {
            self.reset_sync_progress(session_id).await?;
            return Ok(vec![SyncStreamEvent::new(
                SyncEntityType::SyncResetV1,
                serde_json::json!({}),
                ParsedAck::format_parts(SyncEntityType::SyncResetV1, "reset", None),
            )]);
        }

        let now_id = safe_entity_update_watermark(&self.db).await?;
        let is_elevated = principal.is_elevated(now);
        let user_id = principal.user_id.into_inner();
        let cluster_group_id = principal.cluster_group_id.into_inner();
        let max_events = limit.clamp(1, 50_000);

        let requested_set: HashSet<SyncRequestType> = request_types.iter().copied().collect();
        let mut events: Vec<SyncStreamEvent> = Vec::new();

        // Pre-fetch commit-safe changelog deletes/revocations below `pg_snapshot_xmin`.
        let needed_delete_types = collect_needed_delete_types(&requested_set);
        let deletes_by_type = if !needed_delete_types.is_empty() {
            self.load_commit_safe_deletes(
                user_id,
                cluster_group_id,
                &needed_delete_types,
                &checkpoints,
                &requested_set,
                max_events,
            )
            .await?
        } else {
            HashMap::new()
        };

        for &req_type in SYNC_TYPES_ORDER {
            if !requested_set.contains(&req_type) || events.len() >= max_events {
                continue;
            }
            let remaining = max_events - events.len();
            match req_type {
                SyncRequestType::AuthUsersV1 => {
                    self.stream_auth_users(
                        user_id,
                        now_id,
                        SyncEntityType::AuthUserV1,
                        false,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::AuthUsersV2 => {
                    self.stream_auth_users(
                        user_id,
                        now_id,
                        SyncEntityType::AuthUserV2,
                        true,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::UsersV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::UserDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_users_v1(now_id, &checkpoints, rem, &mut events).await?;
                    }
                }
                SyncRequestType::UserMetadataV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::UserMetadataDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_user_metadata_v1(user_id, now_id, &checkpoints, rem, &mut events)
                            .await?;
                    }
                }
                SyncRequestType::PartnersV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::PartnerDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_partners_v1(user_id, now_id, &checkpoints, rem, &mut events)
                            .await?;
                    }
                }
                SyncRequestType::AssetsV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_assets_v2(
                            user_id,
                            now_id,
                            is_elevated,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AssetExifsV1 => {
                    self.stream_asset_exifs_v1(
                        user_id,
                        now_id,
                        is_elevated,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::AssetEditsV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetEditDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_asset_edits_v1(
                            user_id,
                            now_id,
                            is_elevated,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AssetMetadataV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetMetadataDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_asset_metadata_v1(
                            user_id,
                            now_id,
                            is_elevated,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AssetOcrV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetOcrDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_asset_ocr_v1(
                            user_id,
                            now_id,
                            is_elevated,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::StacksV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::StackDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_stacks_v1(user_id, now_id, &checkpoints, rem, &mut events)
                            .await?;
                    }
                }
                SyncRequestType::PartnerAssetsV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::PartnerAssetDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_partner_assets_v2(
                            session_id,
                            user_id,
                            now_id,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::PartnerAssetExifsV1 => {
                    self.stream_partner_asset_exifs_v1(
                        session_id,
                        user_id,
                        now_id,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::PartnerStacksV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::PartnerStackDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_partner_stacks_v1(
                            session_id,
                            user_id,
                            now_id,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AlbumsV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AlbumDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_albums(
                            user_id,
                            now_id,
                            false,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AlbumsV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AlbumDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_albums(
                            user_id,
                            now_id,
                            true,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AlbumUsersV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AlbumUserDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_album_users_v1(
                            session_id,
                            user_id,
                            now_id,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AlbumToAssetsV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AlbumToAssetDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_album_to_assets_v1(
                            session_id,
                            user_id,
                            now_id,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AlbumAssetsV2 => {
                    self.stream_album_assets_v2(
                        session_id,
                        user_id,
                        now_id,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::AlbumAssetExifsV1 => {
                    self.stream_album_asset_exifs_v1(
                        session_id,
                        user_id,
                        now_id,
                        &checkpoints,
                        remaining,
                        &mut events,
                    )
                    .await?;
                }
                SyncRequestType::MemoriesV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::MemoryDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_memories(
                            user_id,
                            now_id,
                            false,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::MemoriesV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::MemoryDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_memories(
                            user_id,
                            now_id,
                            true,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::MemoryToAssetsV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::MemoryToAssetDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_memory_to_assets(
                            user_id,
                            now_id,
                            false,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::MemoryToAssetsV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::MemoryToAssetDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_memory_to_assets(
                            user_id,
                            now_id,
                            true,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::PeopleV1 => {
                    push_deletes(&deletes_by_type, SyncEntityType::PersonDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_people_v1(user_id, now_id, &checkpoints, rem, &mut events)
                            .await?;
                    }
                }
                SyncRequestType::AssetFacesV2 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetFaceDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_asset_faces(
                            user_id,
                            cluster_group_id,
                            now_id,
                            is_elevated,
                            false,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AssetFacesV3 => {
                    push_deletes(&deletes_by_type, SyncEntityType::AssetFaceDeleteV1, remaining, &mut events);
                    let rem = max_events.saturating_sub(events.len());
                    if rem > 0 {
                        self.stream_asset_faces(
                            user_id,
                            cluster_group_id,
                            now_id,
                            is_elevated,
                            true,
                            &checkpoints,
                            rem,
                            &mut events,
                        )
                        .await?;
                    }
                }
                SyncRequestType::AssetsV1
                | SyncRequestType::AssetFacesV1
                | SyncRequestType::PartnerAssetsV1
                | SyncRequestType::AlbumAssetsV1 => {}
            }
        }

        events.push(SyncStreamEvent::new(
            SyncEntityType::SyncCompleteV1,
            serde_json::json!({}),
            ParsedAck::format_parts(SyncEntityType::SyncCompleteV1, now_id, None),
        ));

        Ok(events)
    }

    async fn load_checkpoints(
        &self,
        session_id: SessionId,
    ) -> ApiResult<HashMap<SyncEntityType, CheckpointRecord>> {
        let rows = sqlx::query(
            "SELECT entity_type, ack, updated_at
               FROM session_sync_checkpoints
              WHERE session_id = $1",
        )
        .bind(session_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let mut map = HashMap::new();
        for row in rows {
            let raw_type: String = row.get("entity_type");
            let raw_ack: String = row.get("ack");
            let updated_at: DateTime<Utc> = row.get("updated_at");
            if let Some(et) = SyncEntityType::from_str_opt(&raw_type)
                && let Ok(parsed) = ParsedAck::parse(&raw_ack)
            {
                map.insert(
                    et,
                    CheckpointRecord {
                        parsed,
                        updated_at,
                    },
                );
            }
        }
        Ok(map)
    }

    fn needs_30_day_reset(
        &self,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        now: DateTime<Utc>,
    ) -> bool {
        let Some(complete) = checkpoints.get(&SyncEntityType::SyncCompleteV1) else {
            return false;
        };
        let cutoff = now - Duration::days(MAX_SYNC_AGE_DAYS);
        if let Some(uuid_ts) = complete
            .parsed
            .update_uuid()
            .and_then(extract_uuid_v7_timestamp)
        {
            return uuid_ts < cutoff;
        }
        complete.updated_at < cutoff
    }

    async fn upsert_backfill_checkpoint(
        &self,
        session_id: SessionId,
        entity_type: SyncEntityType,
        create_id: Uuid,
    ) -> ApiResult<()> {
        let ack = ParsedAck::format_parts(entity_type, create_id, Some(COMPLETE_EXTRA_ID));
        sqlx::query(
            "INSERT INTO session_sync_checkpoints (session_id, entity_type, ack)
             VALUES ($1, $2, $3)
             ON CONFLICT (session_id, entity_type)
             DO UPDATE SET ack = EXCLUDED.ack",
        )
        .bind(session_id.into_inner())
        .bind(entity_type.as_str())
        .bind(ack)
        .execute(self.db.pool())
        .await?;
        Ok(())
    }

    async fn load_commit_safe_deletes(
        &self,
        user_id: Uuid,
        cluster_group_id: Uuid,
        needed_types: &HashSet<SyncEntityType>,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        requested_set: &HashSet<SyncRequestType>,
        limit: usize,
    ) -> ApiResult<HashMap<SyncEntityType, Vec<SyncStreamEvent>>> {
        let mut cursors: HashMap<SyncEntityType, (i64, i64)> = HashMap::new();
        let mut min_cursor: Option<(i64, i64)> = None;

        for &dt in needed_types {
            let cur = self.resolve_changelog_cursor(dt, checkpoints).await?;
            cursors.insert(dt, cur);
            min_cursor = Some(match min_cursor {
                None => cur,
                Some(prev) => prev.min(cur),
            });
        }

        let (start_txid, start_seq) = min_cursor.unwrap_or((0, 0));
        let mut out: HashMap<SyncEntityType, Vec<SyncStreamEvent>> = HashMap::new();

        // Read user-visible changelog entries strictly below `pg_snapshot_xmin`.
        let mut cur_txid = start_txid;
        let mut cur_seq = start_seq;
        let mut total_collected = 0usize;
        let mut max_xmin: i64;

        loop {
            let (xmin, batch) = read_user_changelog(
                &self.db,
                user_id,
                cluster_group_id,
                cur_txid,
                cur_seq,
                2000,
            )
            .await?;
            max_xmin = xmin;
            if batch.is_empty() {
                break;
            }
            let batch_len = batch.len();
            for entry in batch {
                cur_txid = entry.txid;
                cur_seq = entry.seq;

                let Some(et) = SyncEntityType::from_str_opt(&entry.entity_type) else {
                    continue;
                };
                if !needed_types.contains(&et) {
                    continue;
                }
                if let Some(recipient) = entry.recipient_user_id
                    && recipient != user_id
                {
                    continue;
                }
                let type_cur = cursors.get(&et).copied().unwrap_or((0, 0));
                if (entry.txid, entry.seq) <= type_cur {
                    continue;
                }
                if let Some(ev) = changelog_entry_to_event(et, &entry) {
                    out.entry(et).or_default().push(ev);
                    total_collected += 1;
                    if total_collected >= limit {
                        break;
                    }
                }
            }
            if batch_len < 2000 || total_collected >= limit {
                break;
            }
        }

        // Also include partner asset/stack deletes from partner owners below the same `xmin` horizon.
        if (requested_set.contains(&SyncRequestType::PartnerAssetsV2)
            || requested_set.contains(&SyncRequestType::PartnerStacksV1))
            && max_xmin > 0
            && total_collected < limit
        {
            if requested_set.contains(&SyncRequestType::PartnerAssetsV2) {
                let pa_cur = cursors
                    .get(&SyncEntityType::PartnerAssetDeleteV1)
                    .copied()
                    .unwrap_or((0, 0));
                let rows = sqlx::query(
                    "SELECT seq, txid::text::bigint AS txid_num, update_id, entity_id
                       FROM sync_changelog
                      WHERE txid::text::bigint < $1
                        AND (txid::text::bigint > $2 OR (txid::text::bigint = $2 AND seq > $3))
                        AND entity_type = 'AssetDeleteV1'
                        AND owner_id IN (SELECT shared_by_id FROM v_partners WHERE shared_with_id = $4)
                      ORDER BY txid ASC, seq ASC
                      LIMIT $5",
                )
                .bind(max_xmin)
                .bind(pa_cur.0)
                .bind(pa_cur.1)
                .bind(user_id)
                .bind((limit - total_collected).min(2000) as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let txid: i64 = r.get("txid_num");
                    let seq: i64 = r.get("seq");
                    let update_id: Uuid = r.get("update_id");
                    let asset_id: Uuid = r.get("entity_id");
                    let ack = ParsedAck::format_parts(
                        SyncEntityType::PartnerAssetDeleteV1,
                        update_id,
                        Some(&encode_changelog_cursor(txid, seq)),
                    );
                    out.entry(SyncEntityType::PartnerAssetDeleteV1)
                        .or_default()
                        .push(SyncStreamEvent::new(
                            SyncEntityType::PartnerAssetDeleteV1,
                            serde_json::json!({ "assetId": asset_id }),
                            ack,
                        ));
                }
            }

            if requested_set.contains(&SyncRequestType::PartnerStacksV1) {
                let ps_cur = cursors
                    .get(&SyncEntityType::PartnerStackDeleteV1)
                    .copied()
                    .unwrap_or((0, 0));
                let rows = sqlx::query(
                    "SELECT seq, txid::text::bigint AS txid_num, update_id, entity_id
                       FROM sync_changelog
                      WHERE txid::text::bigint < $1
                        AND (txid::text::bigint > $2 OR (txid::text::bigint = $2 AND seq > $3))
                        AND entity_type = 'StackDeleteV1'
                        AND owner_id IN (SELECT shared_by_id FROM v_partners WHERE shared_with_id = $4)
                      ORDER BY txid ASC, seq ASC
                      LIMIT $5",
                )
                .bind(max_xmin)
                .bind(ps_cur.0)
                .bind(ps_cur.1)
                .bind(user_id)
                .bind((limit - total_collected).min(2000) as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let txid: i64 = r.get("txid_num");
                    let seq: i64 = r.get("seq");
                    let update_id: Uuid = r.get("update_id");
                    let stack_id: Uuid = r.get("entity_id");
                    let ack = ParsedAck::format_parts(
                        SyncEntityType::PartnerStackDeleteV1,
                        update_id,
                        Some(&encode_changelog_cursor(txid, seq)),
                    );
                    out.entry(SyncEntityType::PartnerStackDeleteV1)
                        .or_default()
                        .push(SyncStreamEvent::new(
                            SyncEntityType::PartnerStackDeleteV1,
                            serde_json::json!({ "stackId": stack_id }),
                            ack,
                        ));
                }
            }
        }

        Ok(out)
    }

    async fn resolve_changelog_cursor(
        &self,
        entity_type: SyncEntityType,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
    ) -> ApiResult<(i64, i64)> {
        let Some(cp) = checkpoints.get(&entity_type) else {
            return Ok((0, 0));
        };
        if let Some(extra) = cp.parsed.extra_id.as_deref()
            && let Some(cur) = decode_changelog_cursor(extra)
        {
            return Ok(cur);
        }
        if let Some(uid) = cp.parsed.update_uuid() {
            let found: Option<(i64, i64)> = sqlx::query_as(
                "SELECT txid::text::bigint, seq FROM sync_changelog WHERE update_id = $1 LIMIT 1",
            )
            .bind(uid)
            .fetch_optional(self.db.pool())
            .await?;
            if let Some(cur) = found {
                return Ok(cur);
            }
        }
        Ok((0, 0))
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_auth_users(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        entity_type: SyncEntityType,
        v2: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, entity_type);
        let rows = sqlx::query(
            "SELECT id, email, name, profile_image_path, avatar_color, profile_changed_at,
                    is_admin, pin_code_hash, oauth_id, storage_label, quota_size_in_bytes,
                    quota_usage_in_bytes, deleted_at, update_id
               FROM users
              WHERE id = $1
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let profile_image_path: String = r.get("profile_image_path");
            let pin_code_hash: Option<String> = r.get("pin_code_hash");
            let oauth_id: Option<String> = r.get("oauth_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "name": r.get::<String, _>("name"),
                "email": r.get::<String, _>("email"),
                "avatarColor": r.get::<Option<String>, _>("avatar_color"),
                "deletedAt": r.get::<Option<DateTime<Utc>>, _>("deleted_at"),
                "hasProfileImage": !profile_image_path.is_empty(),
                "profileChangedAt": r.get::<DateTime<Utc>, _>("profile_changed_at"),
                "isAdmin": r.get::<bool, _>("is_admin"),
                "pinCode": pin_code_hash.map(|_| "set"),
                "oauthId": if v2 { serde_json::json!(oauth_id) } else { serde_json::json!(oauth_id.unwrap_or_default()) },
                "storageLabel": r.get::<Option<String>, _>("storage_label"),
                "quotaSizeInBytes": r.get::<Option<i64>, _>("quota_size_in_bytes"),
                "quotaUsageInBytes": r.get::<i64, _>("quota_usage_in_bytes"),
            });
            events.push(SyncStreamEvent::new(
                entity_type,
                data,
                ParsedAck::format_parts(entity_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_users_v1(
        &self,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::UserV1);
        let rows = sqlx::query(
            "SELECT id, email, name, profile_image_path, avatar_color, profile_changed_at,
                    deleted_at, update_id
               FROM users
              WHERE update_id < $1
                AND ($2::uuid IS NULL OR update_id > $2)
              ORDER BY update_id ASC
              LIMIT $3",
        )
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let profile_image_path: String = r.get("profile_image_path");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "name": r.get::<String, _>("name"),
                "email": r.get::<String, _>("email"),
                "avatarColor": r.get::<Option<String>, _>("avatar_color"),
                "deletedAt": r.get::<Option<DateTime<Utc>>, _>("deleted_at"),
                "hasProfileImage": !profile_image_path.is_empty(),
                "profileChangedAt": r.get::<DateTime<Utc>, _>("profile_changed_at"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::UserV1,
                data,
                ParsedAck::format_parts(SyncEntityType::UserV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_user_metadata_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::UserMetadataV1);
        let rows = sqlx::query(
            "SELECT user_id, key, value, update_id
               FROM user_metadata
              WHERE user_id = $1
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "userId": r.get::<Uuid, _>("user_id"),
                "key": r.get::<String, _>("key"),
                "value": r.get::<serde_json::Value, _>("value"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::UserMetadataV1,
                data,
                ParsedAck::format_parts(SyncEntityType::UserMetadataV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_assets_v2(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::AssetV2);
        let rows = sqlx::query(
            "SELECT id, owner_id, original_file_name, thumbhash, checksum_sha1,
                    file_created_at, file_modified_at, created_at, local_date_time,
                    duration_ms, type, deleted_at, is_favorite, visibility,
                    live_photo_video_id, stack_id, library_id, width, height, is_edited,
                    update_id
               FROM assets
              WHERE owner_id = $1
                AND status NOT IN ('deleted', 'partial')
                AND ($2 OR visibility <> 'locked')
                AND update_id < $3
                AND ($4::uuid IS NULL OR update_id > $4)
              ORDER BY update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(is_elevated)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            events.push(SyncStreamEvent::new(
                SyncEntityType::AssetV2,
                row_to_sync_asset_v2(&r, None),
                ParsedAck::format_parts(SyncEntityType::AssetV2, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_asset_exifs_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::AssetExifV1);
        let rows = sqlx::query(
            "SELECT e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                    e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                    e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                    e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                    e.iso, e.exposure_time, e.profile_description, e.rating, e.fps, e.update_id
               FROM asset_exif e
               JOIN assets a ON a.id = e.asset_id
              WHERE a.owner_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND ($2 OR a.visibility <> 'locked')
                AND e.update_id < $3
                AND ($4::uuid IS NULL OR e.update_id > $4)
              ORDER BY e.update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(is_elevated)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            events.push(SyncStreamEvent::new(
                SyncEntityType::AssetExifV1,
                row_to_sync_asset_exif_v1(&r),
                ParsedAck::format_parts(SyncEntityType::AssetExifV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_asset_edits_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::AssetEditV1);
        let rows = sqlx::query(
            "SELECT ae.id, ae.asset_id, ae.action, ae.parameters, ae.sequence, ae.update_id
               FROM asset_edits ae
               JOIN assets a ON a.id = ae.asset_id
              WHERE a.owner_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND ($2 OR a.visibility <> 'locked')
                AND ae.update_id < $3
                AND ($4::uuid IS NULL OR ae.update_id > $4)
              ORDER BY ae.update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(is_elevated)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "assetId": r.get::<Uuid, _>("asset_id"),
                "action": r.get::<String, _>("action"),
                "parameters": r.get::<serde_json::Value, _>("parameters"),
                "sequence": r.get::<i32, _>("sequence"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::AssetEditV1,
                data,
                ParsedAck::format_parts(SyncEntityType::AssetEditV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_asset_metadata_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::AssetMetadataV1);
        let rows = sqlx::query(
            "SELECT am.asset_id, am.key, am.value, am.update_id
               FROM asset_metadata am
               JOIN assets a ON a.id = am.asset_id
              WHERE a.owner_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND ($2 OR a.visibility <> 'locked')
                AND am.update_id < $3
                AND ($4::uuid IS NULL OR am.update_id > $4)
              ORDER BY am.update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(is_elevated)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "assetId": r.get::<Uuid, _>("asset_id"),
                "key": r.get::<String, _>("key"),
                "value": r.get::<serde_json::Value, _>("value"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::AssetMetadataV1,
                data,
                ParsedAck::format_parts(SyncEntityType::AssetMetadataV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_asset_ocr_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::AssetOcrV1);
        let rows = sqlx::query(
            "SELECT o.id, o.asset_id, o.x1, o.y1, o.x2, o.y2, o.x3, o.y3, o.x4, o.y4,
                    o.box_score, o.text_score, o.text, o.is_visible, o.update_id
               FROM asset_ocr o
               JOIN assets a ON a.id = o.asset_id
              WHERE a.owner_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND ($2 OR a.visibility <> 'locked')
                AND o.update_id < $3
                AND ($4::uuid IS NULL OR o.update_id > $4)
              ORDER BY o.update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(is_elevated)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "assetId": r.get::<Uuid, _>("asset_id"),
                "x1": r.get::<f32, _>("x1"),
                "y1": r.get::<f32, _>("y1"),
                "x2": r.get::<f32, _>("x2"),
                "y2": r.get::<f32, _>("y2"),
                "x3": r.get::<f32, _>("x3"),
                "y3": r.get::<f32, _>("y3"),
                "x4": r.get::<f32, _>("x4"),
                "y4": r.get::<f32, _>("y4"),
                "boxScore": r.get::<f32, _>("box_score"),
                "textScore": r.get::<f32, _>("text_score"),
                "text": r.get::<String, _>("text"),
                "isVisible": r.get::<bool, _>("is_visible"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::AssetOcrV1,
                data,
                ParsedAck::format_parts(SyncEntityType::AssetOcrV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_albums(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        v2: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let entity_type = if v2 {
            SyncEntityType::AlbumV2
        } else {
            SyncEntityType::AlbumV1
        };
        let after = checkpoint_update_uuid(checkpoints, entity_type);

        // Use GREATEST(a.update_id, vu.update_id) so late grants or user-group joins also emit AlbumV2.
        let rows = sqlx::query(
            "SELECT id, owner_id, album_name, description, album_thumbnail_asset_id,
                    is_activity_enabled, asset_order, created_at, updated_at, effective_update_id
               FROM (
                   SELECT DISTINCT ON (a.id)
                          a.id, a.owner_id, a.album_name, a.description,
                          a.album_thumbnail_asset_id, a.is_activity_enabled, a.asset_order,
                          a.created_at, a.updated_at,
                          GREATEST(a.update_id, vu.update_id) AS effective_update_id
                     FROM albums a
                     JOIN v_album_users vu ON vu.album_id = a.id
                    WHERE vu.user_id = $1
                      AND a.deleted_at IS NULL
                    ORDER BY a.id, GREATEST(a.update_id, vu.update_id) DESC
               ) sub
              WHERE effective_update_id < $2
                AND ($3::uuid IS NULL OR effective_update_id > $3)
              ORDER BY effective_update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("effective_update_id");
            let mut data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "name": r.get::<String, _>("album_name"),
                "description": r.get::<String, _>("description"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                "thumbnailAssetId": r.get::<Option<Uuid>, _>("album_thumbnail_asset_id"),
                "isActivityEnabled": r.get::<bool, _>("is_activity_enabled"),
                "order": r.get::<String, _>("asset_order"),
            });
            if !v2 {
                data["ownerId"] = serde_json::json!(r.get::<Uuid, _>("owner_id"));
            }
            events.push(SyncStreamEvent::new(
                entity_type,
                data,
                ParsedAck::format_parts(entity_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn get_albums_created_after(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        after_create_id: Option<Uuid>,
    ) -> ApiResult<Vec<(Uuid, Uuid)>> {
        let rows = sqlx::query(
            "SELECT album_id, create_id
               FROM (
                   SELECT DISTINCT ON (album_id) album_id, create_id
                     FROM v_album_users
                    WHERE user_id = $1
                    ORDER BY album_id, create_id DESC
               ) sub
              WHERE create_id < $2
                AND ($3::uuid IS NULL OR create_id >= $3)
              ORDER BY create_id ASC",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after_create_id)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| (r.get("album_id"), r.get("create_id")))
            .collect())
    }

    async fn get_partners_created_after(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        after_create_id: Option<Uuid>,
    ) -> ApiResult<Vec<(Uuid, Uuid)>> {
        let rows = sqlx::query(
            "SELECT shared_by_id, create_id
               FROM v_partners
              WHERE shared_with_id = $1
                AND create_id < $2
                AND ($3::uuid IS NULL OR create_id >= $3)
              ORDER BY create_id ASC",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after_create_id)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .into_iter()
            .map(|r| (r.get("shared_by_id"), r.get("create_id")))
            .collect())
    }

    async fn stream_album_users_v1(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::AlbumUserBackfillV1;
        let upsert_type = SyncEntityType::AlbumUserV1;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let upsert_cp = checkpoints.get(&upsert_type).map(|c| &c.parsed);

        let albums = self
            .get_albums_created_after(user_id, now_id, backfill_cp.and_then(ParsedAck::update_uuid))
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = upsert_cp.and_then(ParsedAck::update_uuid) {
            for &(album_id, create_id) in &albums {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT album_id, user_id, role, update_id
                       FROM (
                           SELECT DISTINCT ON (album_id, user_id)
                                  album_id, user_id, role, update_id
                             FROM v_album_users
                            WHERE album_id = $1
                            ORDER BY album_id, user_id, update_id DESC
                       ) sub
                      WHERE update_id < $2
                        AND update_id <= $3
                        AND ($4::uuid IS NULL OR update_id > $4)
                      ORDER BY update_id ASC
                      LIMIT $5",
                )
                .bind(album_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("update_id");
                    let data = serde_json::json!({
                        "albumId": r.get::<Uuid, _>("album_id"),
                        "userId": r.get::<Uuid, _>("user_id"),
                        "role": r.get::<String, _>("role"),
                    });
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        data,
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = albums.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        let after = upsert_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT album_id, user_id, role, update_id
               FROM (
                   SELECT DISTINCT ON (vu.album_id, vu.user_id)
                          vu.album_id, vu.user_id, vu.role, vu.update_id
                     FROM v_album_users vu
                    WHERE vu.album_id IN (SELECT album_id FROM v_album_users WHERE user_id = $1)
                    ORDER BY vu.album_id, vu.user_id, vu.update_id DESC
               ) sub
              WHERE update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "albumId": r.get::<Uuid, _>("album_id"),
                "userId": r.get::<Uuid, _>("user_id"),
                "role": r.get::<String, _>("role"),
            });
            events.push(SyncStreamEvent::new(
                upsert_type,
                data,
                ParsedAck::format_parts(upsert_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_album_to_assets_v1(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::AlbumToAssetBackfillV1;
        let upsert_type = SyncEntityType::AlbumToAssetV1;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let upsert_cp = checkpoints.get(&upsert_type).map(|c| &c.parsed);

        let albums = self
            .get_albums_created_after(user_id, now_id, backfill_cp.and_then(ParsedAck::update_uuid))
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = upsert_cp.and_then(ParsedAck::update_uuid) {
            for &(album_id, create_id) in &albums {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT aa.album_id, aa.asset_id, aa.update_id
                       FROM album_assets aa
                       JOIN assets a ON a.id = aa.asset_id
                      WHERE aa.album_id = $1
                        AND a.status NOT IN ('deleted', 'partial')
                        AND a.visibility <> 'locked'
                        AND aa.update_id < $2
                        AND aa.update_id <= $3
                        AND ($4::uuid IS NULL OR aa.update_id > $4)
                      ORDER BY aa.update_id ASC
                      LIMIT $5",
                )
                .bind(album_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("update_id");
                    let data = serde_json::json!({
                        "albumId": r.get::<Uuid, _>("album_id"),
                        "assetId": r.get::<Uuid, _>("asset_id"),
                    });
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        data,
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = albums.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        let after = upsert_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT DISTINCT aa.album_id, aa.asset_id, aa.update_id
               FROM album_assets aa
               JOIN assets a ON a.id = aa.asset_id
               JOIN v_album_users vu ON vu.album_id = aa.album_id
              WHERE vu.user_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND a.visibility <> 'locked'
                AND aa.update_id < $2
                AND ($3::uuid IS NULL OR aa.update_id > $3)
              ORDER BY aa.update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "albumId": r.get::<Uuid, _>("album_id"),
                "assetId": r.get::<Uuid, _>("asset_id"),
            });
            events.push(SyncStreamEvent::new(
                upsert_type,
                data,
                ParsedAck::format_parts(upsert_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_album_assets_v2(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::AlbumAssetBackfillV2;
        let update_type = SyncEntityType::AlbumAssetUpdateV2;
        let create_type = SyncEntityType::AlbumAssetCreateV2;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let update_cp = checkpoints.get(&update_type).map(|c| &c.parsed);
        let create_cp = checkpoints.get(&create_type).map(|c| &c.parsed);

        let albums = self
            .get_albums_created_after(user_id, now_id, backfill_cp.and_then(ParsedAck::update_uuid))
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = create_cp.and_then(ParsedAck::update_uuid) {
            for &(album_id, create_id) in &albums {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT a.id, a.owner_id, a.original_file_name, a.thumbhash, a.checksum_sha1,
                            a.file_created_at, a.file_modified_at, a.created_at, a.local_date_time,
                            a.duration_ms, a.type, a.deleted_at,
                            (CASE WHEN a.owner_id = $1 THEN a.is_favorite ELSE false END) AS eff_favorite,
                            a.visibility, a.live_photo_video_id, a.stack_id, a.library_id,
                            a.width, a.height, a.is_edited, aa.update_id AS aa_update_id
                       FROM album_assets aa
                       JOIN assets a ON a.id = aa.asset_id
                      WHERE aa.album_id = $2
                        AND a.status NOT IN ('deleted', 'partial')
                        AND a.visibility <> 'locked'
                        AND aa.update_id < $3
                        AND aa.update_id <= $4
                        AND ($5::uuid IS NULL OR aa.update_id > $5)
                      ORDER BY aa.update_id ASC
                      LIMIT $6",
                )
                .bind(user_id)
                .bind(album_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("aa_update_id");
                    let fav: bool = r.get("eff_favorite");
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        row_to_sync_asset_v2(&r, Some(fav)),
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = albums.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        if let Some(create_end) = create_cp.and_then(ParsedAck::update_uuid) {
            let after_update = update_cp.and_then(ParsedAck::update_uuid);
            let rows = sqlx::query(
                "SELECT DISTINCT ON (a.id, a.update_id)
                        a.id, a.owner_id, a.original_file_name, a.thumbhash, a.checksum_sha1,
                        a.file_created_at, a.file_modified_at, a.created_at, a.local_date_time,
                        a.duration_ms, a.type, a.deleted_at,
                        (CASE WHEN a.owner_id = $1 THEN a.is_favorite ELSE false END) AS eff_favorite,
                        a.visibility, a.live_photo_video_id, a.stack_id, a.library_id,
                        a.width, a.height, a.is_edited, a.update_id AS a_update_id
                   FROM assets a
                   JOIN album_assets aa ON aa.asset_id = a.id
                   JOIN v_album_users vu ON vu.album_id = aa.album_id
                  WHERE vu.user_id = $1
                    AND a.status NOT IN ('deleted', 'partial')
                    AND a.visibility <> 'locked'
                    AND aa.update_id <= $2
                    AND a.update_id < $3
                    AND ($4::uuid IS NULL OR a.update_id > $4)
                  ORDER BY a.update_id ASC, a.id ASC
                  LIMIT $5",
            )
            .bind(user_id)
            .bind(create_end)
            .bind(now_id)
            .bind(after_update)
            .bind(remaining as i64)
            .fetch_all(self.db.pool())
            .await?;

            for r in rows {
                let update_id: Uuid = r.get("a_update_id");
                let fav: bool = r.get("eff_favorite");
                events.push(SyncStreamEvent::new(
                    update_type,
                    row_to_sync_asset_v2(&r, Some(fav)),
                    ParsedAck::format_parts(update_type, update_id, None),
                ));
                remaining -= 1;
                if remaining == 0 {
                    return Ok(());
                }
            }
        }

        if remaining == 0 {
            return Ok(());
        }

        let after_create = create_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT DISTINCT ON (aa.update_id, a.id)
                    a.id, a.owner_id, a.original_file_name, a.thumbhash, a.checksum_sha1,
                    a.file_created_at, a.file_modified_at, a.created_at, a.local_date_time,
                    a.duration_ms, a.type, a.deleted_at,
                    (CASE WHEN a.owner_id = $1 THEN a.is_favorite ELSE false END) AS eff_favorite,
                    a.visibility, a.live_photo_video_id, a.stack_id, a.library_id,
                    a.width, a.height, a.is_edited, aa.update_id AS aa_update_id
               FROM album_assets aa
               JOIN assets a ON a.id = aa.asset_id
               JOIN v_album_users vu ON vu.album_id = aa.album_id
              WHERE vu.user_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND a.visibility <> 'locked'
                AND aa.update_id < $2
                AND ($3::uuid IS NULL OR aa.update_id > $3)
              ORDER BY aa.update_id ASC, a.id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after_create)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        let mut is_first = true;
        for r in rows {
            if is_first {
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(update_type, now_id, None),
                ));
                is_first = false;
                remaining -= 1;
                if remaining == 0 {
                    return Ok(());
                }
            }
            let update_id: Uuid = r.get("aa_update_id");
            let fav: bool = r.get("eff_favorite");
            events.push(SyncStreamEvent::new(
                create_type,
                row_to_sync_asset_v2(&r, Some(fav)),
                ParsedAck::format_parts(create_type, update_id, None),
            ));
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }

        Ok(())
    }

    async fn stream_album_asset_exifs_v1(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::AlbumAssetExifBackfillV1;
        let update_type = SyncEntityType::AlbumAssetExifUpdateV1;
        let create_type = SyncEntityType::AlbumAssetExifCreateV1;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let update_cp = checkpoints.get(&update_type).map(|c| &c.parsed);
        let create_cp = checkpoints.get(&create_type).map(|c| &c.parsed);

        let albums = self
            .get_albums_created_after(user_id, now_id, backfill_cp.and_then(ParsedAck::update_uuid))
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = create_cp.and_then(ParsedAck::update_uuid) {
            for &(album_id, create_id) in &albums {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                            e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                            e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                            e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                            e.iso, e.exposure_time, e.profile_description, e.rating, e.fps,
                            aa.update_id AS aa_update_id
                       FROM album_assets aa
                       JOIN assets a ON a.id = aa.asset_id
                       JOIN asset_exif e ON e.asset_id = aa.asset_id
                      WHERE aa.album_id = $1
                        AND a.status NOT IN ('deleted', 'partial')
                        AND a.visibility <> 'locked'
                        AND aa.update_id < $2
                        AND aa.update_id <= $3
                        AND ($4::uuid IS NULL OR aa.update_id > $4)
                      ORDER BY aa.update_id ASC
                      LIMIT $5",
                )
                .bind(album_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("aa_update_id");
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        row_to_sync_asset_exif_v1(&r),
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = albums.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        if let Some(create_end) = create_cp.and_then(ParsedAck::update_uuid) {
            let after_update = update_cp.and_then(ParsedAck::update_uuid);
            let rows = sqlx::query(
                "SELECT DISTINCT ON (e.update_id, e.asset_id)
                        e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                        e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                        e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                        e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                        e.iso, e.exposure_time, e.profile_description, e.rating, e.fps,
                        e.update_id AS e_update_id
                   FROM asset_exif e
                   JOIN assets a ON a.id = e.asset_id
                   JOIN album_assets aa ON aa.asset_id = e.asset_id
                   JOIN v_album_users vu ON vu.album_id = aa.album_id
                  WHERE vu.user_id = $1
                    AND a.status NOT IN ('deleted', 'partial')
                    AND a.visibility <> 'locked'
                    AND aa.update_id <= $2
                    AND e.update_id < $3
                    AND ($4::uuid IS NULL OR e.update_id > $4)
                  ORDER BY e.update_id ASC, e.asset_id ASC
                  LIMIT $5",
            )
            .bind(user_id)
            .bind(create_end)
            .bind(now_id)
            .bind(after_update)
            .bind(remaining as i64)
            .fetch_all(self.db.pool())
            .await?;

            for r in rows {
                let update_id: Uuid = r.get("e_update_id");
                events.push(SyncStreamEvent::new(
                    update_type,
                    row_to_sync_asset_exif_v1(&r),
                    ParsedAck::format_parts(update_type, update_id, None),
                ));
                remaining -= 1;
                if remaining == 0 {
                    return Ok(());
                }
            }
        }

        if remaining == 0 {
            return Ok(());
        }

        let after_create = create_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT DISTINCT ON (aa.update_id, e.asset_id)
                    e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                    e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                    e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                    e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                    e.iso, e.exposure_time, e.profile_description, e.rating, e.fps,
                    aa.update_id AS aa_update_id
               FROM album_assets aa
               JOIN assets a ON a.id = aa.asset_id
               JOIN asset_exif e ON e.asset_id = aa.asset_id
               JOIN v_album_users vu ON vu.album_id = aa.album_id
              WHERE vu.user_id = $1
                AND a.status NOT IN ('deleted', 'partial')
                AND a.visibility <> 'locked'
                AND aa.update_id < $2
                AND ($3::uuid IS NULL OR aa.update_id > $3)
              ORDER BY aa.update_id ASC, e.asset_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after_create)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        let mut is_first = true;
        for r in rows {
            if is_first {
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(update_type, now_id, None),
                ));
                is_first = false;
                remaining -= 1;
                if remaining == 0 {
                    return Ok(());
                }
            }
            let update_id: Uuid = r.get("aa_update_id");
            events.push(SyncStreamEvent::new(
                create_type,
                row_to_sync_asset_exif_v1(&r),
                ParsedAck::format_parts(create_type, update_id, None),
            ));
            remaining -= 1;
            if remaining == 0 {
                break;
            }
        }
        Ok(())
    }

    async fn stream_partners_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::PartnerV1);
        let rows = sqlx::query(
            "SELECT shared_by_id, shared_with_id, in_timeline, update_id
               FROM v_partners
              WHERE (shared_by_id = $1 OR shared_with_id = $1)
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "sharedById": r.get::<Uuid, _>("shared_by_id"),
                "sharedWithId": r.get::<Uuid, _>("shared_with_id"),
                "inTimeline": r.get::<bool, _>("in_timeline"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::PartnerV1,
                data,
                ParsedAck::format_parts(SyncEntityType::PartnerV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_partner_assets_v2(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::PartnerAssetBackfillV2;
        let upsert_type = SyncEntityType::PartnerAssetV2;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let upsert_cp = checkpoints.get(&upsert_type).map(|c| &c.parsed);

        let partners = self
            .get_partners_created_after(
                user_id,
                now_id,
                backfill_cp.and_then(ParsedAck::update_uuid),
            )
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = upsert_cp.and_then(ParsedAck::update_uuid) {
            for &(partner_id, create_id) in &partners {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT id, owner_id, original_file_name, thumbhash, checksum_sha1,
                            file_created_at, file_modified_at, created_at, local_date_time,
                            duration_ms, type, deleted_at, is_favorite, visibility,
                            live_photo_video_id, stack_id, library_id, width, height, is_edited,
                            update_id
                       FROM assets
                      WHERE owner_id = $1
                        AND status = 'active'
                        AND deleted_at IS NULL
                        AND visibility <> 'locked'
                        AND update_id < $2
                        AND update_id <= $3
                        AND ($4::uuid IS NULL OR update_id > $4)
                      ORDER BY update_id ASC
                      LIMIT $5",
                )
                .bind(partner_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("update_id");
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        row_to_sync_asset_v2(&r, Some(false)),
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = partners.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        let after = upsert_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT id, owner_id, original_file_name, thumbhash, checksum_sha1,
                    file_created_at, file_modified_at, created_at, local_date_time,
                    duration_ms, type, deleted_at, is_favorite, visibility,
                    live_photo_video_id, stack_id, library_id, width, height, is_edited,
                    update_id
               FROM assets
              WHERE owner_id IN (SELECT shared_by_id FROM v_partners WHERE shared_with_id = $1)
                AND status = 'active'
                AND deleted_at IS NULL
                AND visibility <> 'locked'
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            events.push(SyncStreamEvent::new(
                upsert_type,
                row_to_sync_asset_v2(&r, Some(false)),
                ParsedAck::format_parts(upsert_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_partner_asset_exifs_v1(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::PartnerAssetExifBackfillV1;
        let upsert_type = SyncEntityType::PartnerAssetExifV1;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let upsert_cp = checkpoints.get(&upsert_type).map(|c| &c.parsed);

        let partners = self
            .get_partners_created_after(
                user_id,
                now_id,
                backfill_cp.and_then(ParsedAck::update_uuid),
            )
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = upsert_cp.and_then(ParsedAck::update_uuid) {
            for &(partner_id, create_id) in &partners {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                            e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                            e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                            e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                            e.iso, e.exposure_time, e.profile_description, e.rating, e.fps, e.update_id
                       FROM asset_exif e
                       JOIN assets a ON a.id = e.asset_id
                      WHERE a.owner_id = $1
                        AND a.status = 'active'
                        AND a.deleted_at IS NULL
                        AND a.visibility <> 'locked'
                        AND e.update_id < $2
                        AND e.update_id <= $3
                        AND ($4::uuid IS NULL OR e.update_id > $4)
                      ORDER BY e.update_id ASC
                      LIMIT $5",
                )
                .bind(partner_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("update_id");
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        row_to_sync_asset_exif_v1(&r),
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = partners.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        let after = upsert_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT e.asset_id, e.description, e.exif_image_width, e.exif_image_height,
                    e.file_size_in_bytes, e.orientation, e.date_time_original, e.modify_date,
                    e.time_zone, e.latitude, e.longitude, e.projection_type, e.city, e.state,
                    e.country, e.make, e.model, e.lens_model, e.f_number, e.focal_length,
                    e.iso, e.exposure_time, e.profile_description, e.rating, e.fps, e.update_id
               FROM asset_exif e
               JOIN assets a ON a.id = e.asset_id
              WHERE a.owner_id IN (SELECT shared_by_id FROM v_partners WHERE shared_with_id = $1)
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility <> 'locked'
                AND e.update_id < $2
                AND ($3::uuid IS NULL OR e.update_id > $3)
              ORDER BY e.update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            events.push(SyncStreamEvent::new(
                upsert_type,
                row_to_sync_asset_exif_v1(&r),
                ParsedAck::format_parts(upsert_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_stacks_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::StackV1);
        let rows = sqlx::query(
            "SELECT id, owner_id, primary_asset_id, created_at, updated_at, update_id
               FROM stacks
              WHERE owner_id = $1
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                "primaryAssetId": r.get::<Uuid, _>("primary_asset_id"),
                "ownerId": r.get::<Uuid, _>("owner_id"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::StackV1,
                data,
                ParsedAck::format_parts(SyncEntityType::StackV1, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_partner_stacks_v1(
        &self,
        session_id: SessionId,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let backfill_type = SyncEntityType::PartnerStackBackfillV1;
        let upsert_type = SyncEntityType::PartnerStackV1;
        let backfill_cp = checkpoints.get(&backfill_type).map(|c| &c.parsed);
        let upsert_cp = checkpoints.get(&upsert_type).map(|c| &c.parsed);

        let partners = self
            .get_partners_created_after(
                user_id,
                now_id,
                backfill_cp.and_then(ParsedAck::update_uuid),
            )
            .await?;

        let mut remaining = limit;

        if let Some(end_id) = upsert_cp.and_then(ParsedAck::update_uuid) {
            for &(partner_id, create_id) in &partners {
                if remaining == 0 {
                    return Ok(());
                }
                if backfill_cp.is_some_and(|cp| cp.is_backfill_complete(create_id)) {
                    continue;
                }
                let start_id = backfill_cp.and_then(|cp| cp.backfill_start_id(create_id));
                let rows = sqlx::query(
                    "SELECT id, owner_id, primary_asset_id, created_at, updated_at, update_id
                       FROM stacks
                      WHERE owner_id = $1
                        AND update_id < $2
                        AND update_id <= $3
                        AND ($4::uuid IS NULL OR update_id > $4)
                      ORDER BY update_id ASC
                      LIMIT $5",
                )
                .bind(partner_id)
                .bind(now_id)
                .bind(end_id)
                .bind(start_id)
                .bind(remaining as i64)
                .fetch_all(self.db.pool())
                .await?;

                for r in rows {
                    let update_id: Uuid = r.get("update_id");
                    let data = serde_json::json!({
                        "id": r.get::<Uuid, _>("id"),
                        "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                        "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                        "primaryAssetId": r.get::<Uuid, _>("primary_asset_id"),
                        "ownerId": r.get::<Uuid, _>("owner_id"),
                    });
                    events.push(SyncStreamEvent::new(
                        backfill_type,
                        data,
                        ParsedAck::format_parts(
                            backfill_type,
                            create_id,
                            Some(&update_id.to_string()),
                        ),
                    ));
                    remaining -= 1;
                    if remaining == 0 {
                        return Ok(());
                    }
                }
                events.push(SyncStreamEvent::new(
                    SyncEntityType::SyncAckV1,
                    serde_json::json!({}),
                    ParsedAck::format_parts(backfill_type, create_id, Some(COMPLETE_EXTRA_ID)),
                ));
                remaining -= 1;
            }
        } else if let Some(&(_, last_create_id)) = partners.last() {
            self.upsert_backfill_checkpoint(session_id, backfill_type, last_create_id)
                .await?;
        }

        if remaining == 0 {
            return Ok(());
        }

        let after = upsert_cp.and_then(ParsedAck::update_uuid);
        let rows = sqlx::query(
            "SELECT id, owner_id, primary_asset_id, created_at, updated_at, update_id
               FROM stacks
              WHERE owner_id IN (SELECT shared_by_id FROM v_partners WHERE shared_with_id = $1)
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(remaining as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                "primaryAssetId": r.get::<Uuid, _>("primary_asset_id"),
                "ownerId": r.get::<Uuid, _>("owner_id"),
            });
            events.push(SyncStreamEvent::new(
                upsert_type,
                data,
                ParsedAck::format_parts(upsert_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_people_v1(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let after = checkpoint_update_uuid(checkpoints, SyncEntityType::PersonV1);
        let rows = sqlx::query(
            "SELECT person_group_id, owner_id, name, birth_date, is_hidden, is_favorite,
                    color, face_asset_id, created_at, updated_at, update_id
               FROM person_profiles
              WHERE owner_id = $1
                AND update_id < $2
                AND ($3::uuid IS NULL OR update_id > $3)
              ORDER BY update_id ASC
              LIMIT $4",
        )
        .bind(user_id)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let birth_date: Option<chrono::NaiveDate> = r.get("birth_date");
            let birth_dt = birth_date.and_then(|d| {
                d.and_hms_opt(0, 0, 0)
                    .map(|ndt| Utc.from_utc_datetime(&ndt))
            });
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("person_group_id"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                "ownerId": r.get::<Uuid, _>("owner_id"),
                "name": r.get::<String, _>("name"),
                "birthDate": birth_dt,
                "isHidden": r.get::<bool, _>("is_hidden"),
                "isFavorite": r.get::<bool, _>("is_favorite"),
                "color": r.get::<Option<String>, _>("color"),
                "faceAssetId": r.get::<Option<Uuid>, _>("face_asset_id"),
            });
            events.push(SyncStreamEvent::new(
                SyncEntityType::PersonV1,
                data,
                ParsedAck::format_parts(SyncEntityType::PersonV1, update_id, None),
            ));
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn stream_asset_faces(
        &self,
        user_id: Uuid,
        cluster_group_id: Uuid,
        now_id: Uuid,
        is_elevated: bool,
        v3: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let entity_type = if v3 {
            SyncEntityType::AssetFaceV3
        } else {
            SyncEntityType::AssetFaceV2
        };
        let after = checkpoint_update_uuid(checkpoints, entity_type);

        let rows = if v3 {
            sqlx::query(
                "SELECT id, asset_id, person_group_id, image_width, image_height,
                        bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2,
                        source_type, deleted_at, is_visible, update_id
                   FROM asset_faces
                  WHERE cluster_group_id = $1
                    AND (asset_visibility <> 'locked' OR ($2 AND owner_id = $3))
                    AND update_id < $4
                    AND ($5::uuid IS NULL OR update_id > $5)
                  ORDER BY update_id ASC
                  LIMIT $6",
            )
            .bind(cluster_group_id)
            .bind(is_elevated)
            .bind(user_id)
            .bind(now_id)
            .bind(after)
            .bind(limit as i64)
            .fetch_all(self.db.pool())
            .await?
        } else {
            sqlx::query(
                "SELECT id, asset_id, person_group_id, image_width, image_height,
                        bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2,
                        source_type, deleted_at, is_visible, update_id
                   FROM asset_faces
                  WHERE owner_id = $1
                    AND ($2 OR asset_visibility <> 'locked')
                    AND update_id < $3
                    AND ($4::uuid IS NULL OR update_id > $4)
                  ORDER BY update_id ASC
                  LIMIT $5",
            )
            .bind(user_id)
            .bind(is_elevated)
            .bind(now_id)
            .bind(after)
            .bind(limit as i64)
            .fetch_all(self.db.pool())
            .await?
        };

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "assetId": r.get::<Uuid, _>("asset_id"),
                "personId": r.get::<Option<Uuid>, _>("person_group_id"),
                "imageWidth": r.get::<i32, _>("image_width"),
                "imageHeight": r.get::<i32, _>("image_height"),
                "boundingBoxX1": r.get::<i32, _>("bounding_box_x1"),
                "boundingBoxY1": r.get::<i32, _>("bounding_box_y1"),
                "boundingBoxX2": r.get::<i32, _>("bounding_box_x2"),
                "boundingBoxY2": r.get::<i32, _>("bounding_box_y2"),
                "sourceType": r.get::<String, _>("source_type"),
                "deletedAt": r.get::<Option<DateTime<Utc>>, _>("deleted_at"),
                "isVisible": r.get::<bool, _>("is_visible"),
            });
            events.push(SyncStreamEvent::new(
                entity_type,
                data,
                ParsedAck::format_parts(entity_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_memories(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        v2: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let entity_type = if v2 {
            SyncEntityType::MemoryV2
        } else {
            SyncEntityType::MemoryV1
        };
        let after = checkpoint_update_uuid(checkpoints, entity_type);

        // Strictly emit ONLY upstream v3.4.2 legacy enum values on MemoryV1/MemoryV2!
        let allowed_types: &[&str] = if v2 {
            &[MemoryType::OnThisDay.as_str(), MemoryType::Birthday.as_str()]
        } else {
            &[MemoryType::OnThisDay.as_str()]
        };

        let rows = sqlx::query(
            "SELECT id, owner_id, type, data, is_saved, memory_at, seen_at, show_at, hide_at,
                    created_at, updated_at, deleted_at, update_id
               FROM memories
              WHERE owner_id = $1
                AND type = ANY($2)
                AND update_id < $3
                AND ($4::uuid IS NULL OR update_id > $4)
              ORDER BY update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(allowed_types)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "id": r.get::<Uuid, _>("id"),
                "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
                "updatedAt": r.get::<DateTime<Utc>, _>("updated_at"),
                "deletedAt": r.get::<Option<DateTime<Utc>>, _>("deleted_at"),
                "ownerId": r.get::<Uuid, _>("owner_id"),
                "type": r.get::<String, _>("type"),
                "data": r.get::<serde_json::Value, _>("data"),
                "isSaved": r.get::<bool, _>("is_saved"),
                "memoryAt": r.get::<DateTime<Utc>, _>("memory_at"),
                "seenAt": r.get::<Option<DateTime<Utc>>, _>("seen_at"),
                "showAt": r.get::<Option<DateTime<Utc>>, _>("show_at"),
                "hideAt": r.get::<Option<DateTime<Utc>>, _>("hide_at"),
            });
            events.push(SyncStreamEvent::new(
                entity_type,
                data,
                ParsedAck::format_parts(entity_type, update_id, None),
            ));
        }
        Ok(())
    }

    async fn stream_memory_to_assets(
        &self,
        user_id: Uuid,
        now_id: Uuid,
        v2: bool,
        checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
        limit: usize,
        events: &mut Vec<SyncStreamEvent>,
    ) -> ApiResult<()> {
        let entity_type = if v2 {
            SyncEntityType::MemoryToAssetV2
        } else {
            SyncEntityType::MemoryToAssetV1
        };
        let after = checkpoint_update_uuid(checkpoints, entity_type);
        let allowed_types: &[&str] = if v2 {
            &[MemoryType::OnThisDay.as_str(), MemoryType::Birthday.as_str()]
        } else {
            &[MemoryType::OnThisDay.as_str()]
        };

        let rows = sqlx::query(
            "SELECT ma.memory_id, ma.asset_id, ma.update_id
               FROM memory_assets ma
               JOIN memories m ON m.id = ma.memory_id
               JOIN assets a ON a.id = ma.asset_id
              WHERE m.owner_id = $1
                AND m.type = ANY($2)
                AND a.status NOT IN ('deleted', 'partial')
                AND a.visibility <> 'locked'
                AND ma.update_id < $3
                AND ($4::uuid IS NULL OR ma.update_id > $4)
              ORDER BY ma.update_id ASC
              LIMIT $5",
        )
        .bind(user_id)
        .bind(allowed_types)
        .bind(now_id)
        .bind(after)
        .bind(limit as i64)
        .fetch_all(self.db.pool())
        .await?;

        for r in rows {
            let update_id: Uuid = r.get("update_id");
            let data = serde_json::json!({
                "memoryId": r.get::<Uuid, _>("memory_id"),
                "assetId": r.get::<Uuid, _>("asset_id"),
            });
            events.push(SyncStreamEvent::new(
                entity_type,
                data,
                ParsedAck::format_parts(entity_type, update_id, None),
            ));
        }
        Ok(())
    }
}

fn checkpoint_update_uuid(
    checkpoints: &HashMap<SyncEntityType, CheckpointRecord>,
    entity_type: SyncEntityType,
) -> Option<Uuid> {
    checkpoints
        .get(&entity_type)
        .and_then(|c| c.parsed.update_uuid())
}

fn push_deletes(
    deletes_by_type: &HashMap<SyncEntityType, Vec<SyncStreamEvent>>,
    entity_type: SyncEntityType,
    remaining: usize,
    events: &mut Vec<SyncStreamEvent>,
) {
    if let Some(list) = deletes_by_type.get(&entity_type) {
        events.extend(list.iter().take(remaining).cloned());
    }
}

fn collect_needed_delete_types(requested: &HashSet<SyncRequestType>) -> HashSet<SyncEntityType> {
    let mut set = HashSet::new();
    for &req in requested {
        match req {
            SyncRequestType::UsersV1 => {
                set.insert(SyncEntityType::UserDeleteV1);
            }
            SyncRequestType::UserMetadataV1 => {
                set.insert(SyncEntityType::UserMetadataDeleteV1);
            }
            SyncRequestType::PartnersV1 => {
                set.insert(SyncEntityType::PartnerDeleteV1);
            }
            SyncRequestType::AssetsV2 => {
                set.insert(SyncEntityType::AssetDeleteV1);
            }
            SyncRequestType::AssetEditsV1 => {
                set.insert(SyncEntityType::AssetEditDeleteV1);
            }
            SyncRequestType::AssetMetadataV1 => {
                set.insert(SyncEntityType::AssetMetadataDeleteV1);
            }
            SyncRequestType::AssetOcrV1 => {
                set.insert(SyncEntityType::AssetOcrDeleteV1);
            }
            SyncRequestType::StacksV1 => {
                set.insert(SyncEntityType::StackDeleteV1);
            }
            SyncRequestType::PartnerAssetsV2 => {
                set.insert(SyncEntityType::PartnerAssetDeleteV1);
            }
            SyncRequestType::PartnerStacksV1 => {
                set.insert(SyncEntityType::PartnerStackDeleteV1);
            }
            SyncRequestType::AlbumsV1 | SyncRequestType::AlbumsV2 => {
                set.insert(SyncEntityType::AlbumDeleteV1);
            }
            SyncRequestType::AlbumUsersV1 => {
                set.insert(SyncEntityType::AlbumUserDeleteV1);
            }
            SyncRequestType::AlbumToAssetsV1 => {
                set.insert(SyncEntityType::AlbumToAssetDeleteV1);
            }
            SyncRequestType::MemoriesV1 | SyncRequestType::MemoriesV2 => {
                set.insert(SyncEntityType::MemoryDeleteV1);
            }
            SyncRequestType::MemoryToAssetsV1 | SyncRequestType::MemoryToAssetsV2 => {
                set.insert(SyncEntityType::MemoryToAssetDeleteV1);
            }
            SyncRequestType::PeopleV1 => {
                set.insert(SyncEntityType::PersonDeleteV1);
            }
            SyncRequestType::AssetFacesV2 | SyncRequestType::AssetFacesV3 => {
                set.insert(SyncEntityType::AssetFaceDeleteV1);
            }
            _ => {}
        }
    }
    set
}

fn changelog_entry_to_event(
    et: SyncEntityType,
    entry: &SyncChangelogEntry,
) -> Option<SyncStreamEvent> {
    let data = match et {
        SyncEntityType::UserDeleteV1 => serde_json::json!({ "userId": entry.entity_id }),
        SyncEntityType::UserMetadataDeleteV1 => serde_json::json!({
            "userId": entry.entity_id,
            "key": entry.extra_key.clone().unwrap_or_default(),
        }),
        SyncEntityType::AssetDeleteV1 | SyncEntityType::PartnerAssetDeleteV1 => {
            serde_json::json!({ "assetId": entry.entity_id })
        }
        SyncEntityType::AssetEditDeleteV1 => serde_json::json!({ "editId": entry.entity_id }),
        SyncEntityType::AssetMetadataDeleteV1 => serde_json::json!({
            "assetId": entry.entity_id,
            "key": entry.extra_key.clone().unwrap_or_default(),
        }),
        SyncEntityType::AssetOcrDeleteV1 => serde_json::json!({
            "id": entry.entity_id.to_string(),
            "assetId": entry.secondary_id.map(|id| id.to_string()).unwrap_or_default(),
            "deletedAt": entry.created_at,
        }),
        SyncEntityType::AssetFaceDeleteV1 => serde_json::json!({ "assetFaceId": entry.entity_id }),
        SyncEntityType::PersonDeleteV1 => serde_json::json!({ "personId": entry.entity_id }),
        SyncEntityType::AlbumDeleteV1 => serde_json::json!({ "albumId": entry.entity_id }),
        SyncEntityType::AlbumUserDeleteV1 => serde_json::json!({
            "albumId": entry.entity_id,
            "userId": entry.secondary_id?,
        }),
        SyncEntityType::AlbumToAssetDeleteV1 => serde_json::json!({
            "albumId": entry.entity_id,
            "assetId": entry.secondary_id?,
        }),
        SyncEntityType::MemoryDeleteV1 => serde_json::json!({ "memoryId": entry.entity_id }),
        SyncEntityType::MemoryToAssetDeleteV1 => serde_json::json!({
            "memoryId": entry.entity_id,
            "assetId": entry.secondary_id?,
        }),
        SyncEntityType::StackDeleteV1 | SyncEntityType::PartnerStackDeleteV1 => {
            serde_json::json!({ "stackId": entry.entity_id })
        }
        SyncEntityType::PartnerDeleteV1 => serde_json::json!({
            "sharedById": entry.entity_id,
            "sharedWithId": entry.secondary_id?,
        }),
        _ => return None,
    };

    let ack = ParsedAck::format_parts(
        et,
        entry.update_id,
        Some(&encode_changelog_cursor(entry.txid, entry.seq)),
    );
    Some(SyncStreamEvent::new(et, data, ack))
}

fn row_to_sync_asset_v2(
    r: &sqlx::postgres::PgRow,
    override_favorite: Option<bool>,
) -> serde_json::Value {
    let checksum: Vec<u8> = r.get("checksum_sha1");
    let thumbhash: Option<Vec<u8>> = r.get("thumbhash");
    let is_favorite = override_favorite.unwrap_or_else(|| r.get("is_favorite"));
    serde_json::json!({
        "id": r.get::<Uuid, _>("id"),
        "ownerId": r.get::<Uuid, _>("owner_id"),
        "originalFileName": r.get::<String, _>("original_file_name"),
        "thumbhash": thumbhash.as_deref().map(base64_encode),
        "checksum": base64_encode(&checksum),
        "fileCreatedAt": r.get::<DateTime<Utc>, _>("file_created_at"),
        "fileModifiedAt": r.get::<DateTime<Utc>, _>("file_modified_at"),
        "createdAt": r.get::<DateTime<Utc>, _>("created_at"),
        "localDateTime": r.get::<DateTime<Utc>, _>("local_date_time"),
        "duration": r.get::<Option<i32>, _>("duration_ms"),
        "type": r.get::<String, _>("type"),
        "deletedAt": r.get::<Option<DateTime<Utc>>, _>("deleted_at"),
        "isFavorite": is_favorite,
        "visibility": r.get::<String, _>("visibility"),
        "livePhotoVideoId": r.get::<Option<Uuid>, _>("live_photo_video_id"),
        "stackId": r.get::<Option<Uuid>, _>("stack_id"),
        "libraryId": r.get::<Option<Uuid>, _>("library_id"),
        "width": r.get::<Option<i32>, _>("width"),
        "height": r.get::<Option<i32>, _>("height"),
        "isEdited": r.get::<bool, _>("is_edited"),
    })
}

fn row_to_sync_asset_exif_v1(r: &sqlx::postgres::PgRow) -> serde_json::Value {
    serde_json::json!({
        "assetId": r.get::<Uuid, _>("asset_id"),
        "description": r.get::<String, _>("description"),
        "exifImageWidth": r.get::<Option<i32>, _>("exif_image_width"),
        "exifImageHeight": r.get::<Option<i32>, _>("exif_image_height"),
        "fileSizeInByte": r.get::<Option<i64>, _>("file_size_in_bytes"),
        "orientation": r.get::<Option<String>, _>("orientation"),
        "dateTimeOriginal": r.get::<Option<DateTime<Utc>>, _>("date_time_original"),
        "modifyDate": r.get::<Option<DateTime<Utc>>, _>("modify_date"),
        "timeZone": r.get::<Option<String>, _>("time_zone"),
        "latitude": r.get::<Option<f64>, _>("latitude"),
        "longitude": r.get::<Option<f64>, _>("longitude"),
        "projectionType": r.get::<Option<String>, _>("projection_type"),
        "city": r.get::<Option<String>, _>("city"),
        "state": r.get::<Option<String>, _>("state"),
        "country": r.get::<Option<String>, _>("country"),
        "make": r.get::<Option<String>, _>("make"),
        "model": r.get::<Option<String>, _>("model"),
        "lensModel": r.get::<Option<String>, _>("lens_model"),
        "fNumber": r.get::<Option<f64>, _>("f_number"),
        "focalLength": r.get::<Option<f64>, _>("focal_length"),
        "iso": r.get::<Option<i32>, _>("iso"),
        "exposureTime": r.get::<Option<String>, _>("exposure_time"),
        "profileDescription": r.get::<Option<String>, _>("profile_description"),
        "rating": r.get::<Option<i16>, _>("rating"),
        "fps": r.get::<Option<f64>, _>("fps"),
    })
}

/// Extract embedded millisecond timestamp from an RFC 9562 UUIDv7.
fn extract_uuid_v7_timestamp(id: Uuid) -> Option<DateTime<Utc>> {
    if id.get_version_num() != 7 {
        return None;
    }
    let b = id.as_bytes();
    let ms = ((b[0] as u64) << 40)
        | ((b[1] as u64) << 32)
        | ((b[2] as u64) << 24)
        | ((b[3] as u64) << 16)
        | ((b[4] as u64) << 8)
        | (b[5] as u64);
    DateTime::from_timestamp_millis(ms as i64)
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = chunk[0] as usize;
        let b1 = *chunk.get(1).unwrap_or(&0) as usize;
        let b2 = *chunk.get(2).unwrap_or(&0) as usize;
        out.push(TABLE[b0 >> 2] as char);
        out.push(TABLE[((b0 & 0x03) << 4) | (b1 >> 4)] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((b1 & 0x0f) << 2) | (b2 >> 6)] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[b2 & 0x3f] as char);
        } else {
            out.push('=');
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ack_round_trip_and_cursor() {
        let uid = Uuid::now_v7();
        let ack = ParsedAck::format_parts(SyncEntityType::AssetV2, uid, None);
        let parsed = ParsedAck::parse(&ack).unwrap();
        assert_eq!(parsed.entity_type, SyncEntityType::AssetV2);
        assert_eq!(parsed.update_id, uid.to_string());
        assert_eq!(parsed.extra_id, None);

        let cur = encode_changelog_cursor(420, 7);
        let del_ack = ParsedAck::format_parts(SyncEntityType::AssetDeleteV1, uid, Some(&cur));
        let parsed_del = ParsedAck::parse(&del_ack).unwrap();
        assert_eq!(parsed_del.entity_type, SyncEntityType::AssetDeleteV1);
        assert_eq!(
            decode_changelog_cursor(parsed_del.extra_id.as_deref().unwrap()),
            Some((420, 7))
        );

        assert!(ParsedAck::parse("AssetV2").is_err());
        assert!(ParsedAck::parse("UnknownType|123").is_err());
        assert!(ParsedAck::parse("AssetV2|123|").is_err());
    }

    #[test]
    fn base64_matches_standard_vectors() {
        assert_eq!(base64_encode(b""), "");
        assert_eq!(base64_encode(b"f"), "Zg==");
        assert_eq!(base64_encode(b"fo"), "Zm8=");
        assert_eq!(base64_encode(b"foo"), "Zm9v");
        assert_eq!(base64_encode(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn extracts_uuid_v7_timestamp() {
        let now = Utc::now();
        let id = Uuid::now_v7();
        let extracted = extract_uuid_v7_timestamp(id).unwrap();
        assert!((extracted - now).num_seconds().abs() <= 2);
    }
}
