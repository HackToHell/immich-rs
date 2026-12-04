use async_trait::async_trait;
use immich_core::{ApiError, ApiResult, RealtimeHub, UserId};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use socketioxide::extract::{SocketRef, TryData};
use socketioxide::layer::SocketIoLayer;
use socketioxide::SocketIo;
use tokio::sync::broadcast;
use uuid::Uuid;

/// Upstream Immich v3.4.2 Socket.IO event names.
pub mod events {
    pub const ON_UPLOAD_SUCCESS: &str = "on_upload_success";
    pub const ON_ASSET_DELETE: &str = "on_asset_delete";
    pub const ON_ASSET_TRASH: &str = "on_asset_trash";
    pub const ON_ASSET_RESTORE: &str = "on_asset_restore";
    pub const ON_ASSET_UPDATE: &str = "on_asset_update";
    pub const ON_ASSET_STACK_UPDATE: &str = "on_asset_stack_update";
    pub const ON_PERSON_THUMBNAIL: &str = "on_person_thumbnail";
    pub const ON_SERVER_VERSION: &str = "on_server_version";
    pub const ON_CONFIG_UPDATE: &str = "on_config_update";
    pub const ON_SESSION_DELETE: &str = "on_session_delete";
    pub const ON_NOTIFICATION: &str = "on_notification";

    pub const ALL: &[&str] = &[
        ON_UPLOAD_SUCCESS,
        ON_ASSET_DELETE,
        ON_ASSET_TRASH,
        ON_ASSET_RESTORE,
        ON_ASSET_UPDATE,
        ON_ASSET_STACK_UPDATE,
        ON_PERSON_THUMBNAIL,
        ON_SERVER_VERSION,
        ON_CONFIG_UPDATE,
        ON_SESSION_DELETE,
        ON_NOTIFICATION,
    ];
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RealtimeEvent {
    pub user_id: Option<UserId>,
    pub room: Option<String>,
    pub event: String,
    pub payload: serde_json::Value,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SocketAuthPayload {
    token: Option<String>,
    access_token: Option<String>,
    api_key: Option<String>,
    user_id: Option<Uuid>,
}

pub fn user_room(user_id: UserId) -> String {
    format!("user:{user_id}")
}

/// Socket.IO 4 real-time hub implementing `immich_core::RealtimeHub` with an in-process
/// `tokio::sync::broadcast` mirror for internal subscribers and integration tests.
#[derive(Clone)]
pub struct SocketIoRealtimeHub {
    io: SocketIo,
    tx: broadcast::Sender<RealtimeEvent>,
}

impl SocketIoRealtimeHub {
    /// Create a Socket.IO 4 hub + Axum/Tower layer authenticated against `db` on `/api/socket.io`.
    pub fn new(db: Db) -> (SocketIoLayer, Self) {
        Self::with_options(Some(db), "/api/socket.io")
    }

    /// Create a standalone hub + layer without database token verification (useful in unit tests).
    pub fn standalone() -> (SocketIoLayer, Self) {
        Self::with_options(None, "/socket.io")
    }

    /// Create a Socket.IO 4 hub + layer with custom `req_path` (e.g. `"/api/socket.io"` or `"/socket.io"`).
    pub fn with_options(db: Option<Db>, req_path: &str) -> (SocketIoLayer, Self) {
        let (layer, io) = SocketIo::builder()
            .req_path(req_path.to_string())
            .build_layer();
        let (tx, _rx) = broadcast::channel(1024);

        let db_for_ns = db.clone();
        io.ns("/", move |socket: SocketRef, TryData(auth): TryData<SocketAuthPayload>| {
            let db = db_for_ns.clone();
            async move {
                let auth = auth.ok();
                match authenticate_socket(&socket, auth.as_ref(), db.as_ref()).await {
                    Some(uid) => {
                        let room = user_room(uid);
                        socket.join(room.clone());
                        tracing::debug!(socket_id = %socket.id, room = %room, "Socket.IO client joined user room");
                    }
                    None => {
                        tracing::debug!(socket_id = %socket.id, "rejecting unauthenticated Socket.IO client");
                        let _ = socket.disconnect();
                    }
                }
            }
        });

        (layer, Self { io, tx })
    }

    pub fn io(&self) -> &SocketIo {
        &self.io
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RealtimeEvent> {
        self.tx.subscribe()
    }

    pub async fn emit_upload_success(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_UPLOAD_SUCCESS, payload)
            .await
    }

    pub async fn emit_asset_delete(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_ASSET_DELETE, payload)
            .await
    }

    pub async fn emit_asset_trash(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_ASSET_TRASH, payload)
            .await
    }

    pub async fn emit_asset_restore(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_ASSET_RESTORE, payload)
            .await
    }

    pub async fn emit_asset_update(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_ASSET_UPDATE, payload)
            .await
    }

    pub async fn emit_asset_stack_update(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_ASSET_STACK_UPDATE, payload)
            .await
    }

    pub async fn emit_person_thumbnail(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_PERSON_THUMBNAIL, payload)
            .await
    }

    pub async fn emit_server_version(&self, payload: serde_json::Value) -> ApiResult<()> {
        self.broadcast(events::ON_SERVER_VERSION, payload).await
    }

    pub async fn emit_config_update(&self, payload: serde_json::Value) -> ApiResult<()> {
        self.broadcast(events::ON_CONFIG_UPDATE, payload).await
    }

    pub async fn emit_session_delete(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_SESSION_DELETE, payload)
            .await
    }

    pub async fn emit_notification(
        &self,
        user_id: UserId,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        self.emit_to_user(user_id, events::ON_NOTIFICATION, payload)
            .await
    }
}

#[async_trait]
impl RealtimeHub for SocketIoRealtimeHub {
    async fn emit_to_user(
        &self,
        user_id: UserId,
        event: &str,
        payload: serde_json::Value,
    ) -> ApiResult<()> {
        let room = user_room(user_id);
        let _ = self.tx.send(RealtimeEvent {
            user_id: Some(user_id),
            room: Some(room.clone()),
            event: event.to_string(),
            payload: payload.clone(),
        });

        if let Some(ns) = self.io.of("/") {
            ns.to(room)
                .emit(event, &payload)
                .await
                .map_err(|e| ApiError::Internal(format!("socket.io emit_to_user failed: {e}")))?;
        }
        Ok(())
    }

    async fn broadcast(&self, event: &str, payload: serde_json::Value) -> ApiResult<()> {
        let _ = self.tx.send(RealtimeEvent {
            user_id: None,
            room: None,
            event: event.to_string(),
            payload: payload.clone(),
        });

        if let Some(ns) = self.io.of("/") {
            ns.emit(event, &payload)
                .await
                .map_err(|e| ApiError::Internal(format!("socket.io broadcast failed: {e}")))?;
        }
        Ok(())
    }
}

async fn authenticate_socket(
    socket: &SocketRef,
    auth: Option<&SocketAuthPayload>,
    db: Option<&Db>,
) -> Option<UserId> {
    let headers = &socket.req_parts().headers;

    let mut session_token: Option<String> = auth
        .and_then(|a| a.token.clone().or_else(|| a.access_token.clone()))
        .filter(|s| !s.is_empty());

    if session_token.is_none()
        && let Some(auth_hdr) = headers.get("authorization").and_then(|v| v.to_str().ok())
        && let Some(bearer) = auth_hdr
            .strip_prefix("Bearer ")
            .or_else(|| auth_hdr.strip_prefix("bearer "))
    {
        session_token = Some(bearer.trim().to_string());
    }

    if session_token.is_none()
        && let Some(hdr) = headers
            .get("x-immich-user-token")
            .and_then(|v| v.to_str().ok())
    {
        let trimmed = hdr.trim();
        if !trimmed.is_empty() {
            session_token = Some(trimmed.to_string());
        }
    }

    if session_token.is_none()
        && let Some(cookie_hdr) = headers.get("cookie").and_then(|v| v.to_str().ok())
    {
        for part in cookie_hdr.split(';') {
            let kv = part.trim();
            if let Some(val) = kv.strip_prefix("immich_access_token=")
                && !val.is_empty()
            {
                session_token = Some(val.to_string());
                break;
            }
        }
    }

    let api_key = auth
        .and_then(|a| a.api_key.clone())
        .filter(|s| !s.is_empty())
        .or_else(|| {
            headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
        });

    let Some(db) = db else {
        return auth.and_then(|a| a.user_id).map(UserId::from_uuid);
    };

    if let Some(token) = session_token {
        let hash = Sha256::digest(token.as_bytes()).to_vec();
        let uid: Option<Uuid> = sqlx::query_scalar(
            "SELECT user_id
               FROM sessions
              WHERE token_hash = $1
                AND (expires_at IS NULL OR expires_at > clock_timestamp())",
        )
        .bind(hash)
        .fetch_optional(db.pool())
        .await
        .ok()
        .flatten();
        if let Some(id) = uid {
            return Some(UserId::from_uuid(id));
        }
    }

    if let Some(key) = api_key {
        let hash = Sha256::digest(key.as_bytes()).to_vec();
        let uid: Option<Uuid> = sqlx::query_scalar(
            "SELECT user_id FROM api_keys WHERE key_hash = $1",
        )
        .bind(hash)
        .fetch_optional(db.pool())
        .await
        .ok()
        .flatten();
        if let Some(id) = uid {
            return Some(UserId::from_uuid(id));
        }
    }

    None
}
