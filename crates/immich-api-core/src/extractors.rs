use crate::crypto::{constant_time_eq, sha256_bytes, shared_link_cookie_token};
use crate::response::HttpError;
use crate::state::AppState;
use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum_extra::extract::CookieJar;
use chrono::{DateTime, Utc};
use immich_core::{
    AlbumId, ApiError, ApiKeyCtx, ApiKeyId, ApiResult, ClusterGroupId, MemoryId, Permission, Principal,
    SessionCtx, SessionId, SharedLinkCtx, SharedLinkId, SharedLinkType, SmartAlbumId, UserId,
};
use sqlx::Row;
use std::collections::HashSet;
use uuid::Uuid;

pub const COOKIE_ACCESS_TOKEN: &str = "immich_access_token";
pub const COOKIE_SHARED_LINK_TOKEN: &str = "immich_shared_link_token";
pub const HEADER_API_KEY: &str = "x-api-key";
pub const HEADER_SESSION_TOKEN: &str = "x-immich-session-token";
pub const HEADER_SHARE_KEY: &str = "x-immich-share-key";
pub const HEADER_SHARE_SLUG: &str = "x-immich-share-slug";

/// Authenticated user principal extractor (rejects anonymous and shared-link-only callers).
#[derive(Debug, Clone)]
pub struct AuthUser(pub Principal);

/// Admin-only principal extractor (`principal.is_admin == true`, non-shared-link).
#[derive(Debug, Clone)]
pub struct AdminUser(pub Principal);

/// Authenticated user OR valid shared-link visitor extractor.
#[derive(Debug, Clone)]
pub struct AuthOrSharedLink(pub Principal);

/// Optional authentication extractor (for public routes that behave differently when signed in).
#[derive(Debug, Clone)]
pub struct OptionalAuth(pub Option<Principal>);

pub fn require_permission(principal: &Principal, perm: Permission) -> ApiResult<()> {
    if principal.has_permission(perm) {
        Ok(())
    } else {
        Err(ApiError::Forbidden(format!(
            "missing required permission: {}",
            perm.as_str()
        )))
    }
}

pub fn require_admin(principal: &Principal) -> ApiResult<()> {
    if principal.is_admin && !principal.is_shared_link() {
        Ok(())
    } else {
        Err(ApiError::Forbidden("administrator privileges required".into()))
    }
}

fn query_param(parts: &Parts, key: &str) -> Option<String> {
    let query = parts.uri.query()?;
    for pair in query.split('&') {
        if let Some((k, v)) = pair.split_once('=')
            && k == key
            && !v.is_empty()
        {
            return Some(v.to_string());
        }
    }
    None
}

fn header_str(parts: &Parts, name: &str) -> Option<String> {
    parts
        .headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

async fn resolve_principal(parts: &Parts, state: &AppState) -> ApiResult<Option<Principal>> {
    let now = state.clock.now();

    // 1) API Key (`x-api-key` header or `apiKey` query)
    if let Some(raw_key) = header_str(parts, HEADER_API_KEY).or_else(|| query_param(parts, "apiKey")) {
        let key_hash = sha256_bytes(raw_key.as_bytes());
        let mut row = sqlx::query(
            "SELECT ak.id, ak.user_id, ak.permissions, u.is_admin, u.cluster_group_id, u.deleted_at
               FROM api_keys ak
               JOIN users u ON u.id = ak.user_id
              WHERE ak.key_hash = $1 AND u.deleted_at IS NULL",
        )
        .bind(&key_hash)
        .fetch_optional(state.db.pool())
        .await?;

        if row.is_none()
            && let Some(ref bridge) = state.legacy_bridge
            && tokio::time::timeout(
                std::time::Duration::from_secs(5),
                bridge.sync_api_key_by_hash(&key_hash),
            )
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or(false)
        {
            row = sqlx::query(
                "SELECT ak.id, ak.user_id, ak.permissions, u.is_admin, u.cluster_group_id, u.deleted_at
                   FROM api_keys ak
                   JOIN users u ON u.id = ak.user_id
                  WHERE ak.key_hash = $1 AND u.deleted_at IS NULL",
            )
            .bind(&key_hash)
            .fetch_optional(state.db.pool())
            .await?;
        }

        let Some(r) = row else {
            return Err(ApiError::Unauthorized("invalid API key".into()));
        };
        let perms_raw: Vec<String> = r.get("permissions");
        let permissions: HashSet<Permission> = perms_raw
            .iter()
            .filter_map(|s| Permission::from_str_opt(s))
            .collect();

        return Ok(Some(Principal {
            user_id: UserId::from_uuid(r.get("user_id")),
            cluster_group_id: ClusterGroupId::from_uuid(r.get("cluster_group_id")),
            is_admin: r.get("is_admin"),
            is_service_principal: false,
            session: None,
            api_key: Some(ApiKeyCtx {
                id: ApiKeyId::from_uuid(r.get("id")),
                permissions,
            }),
            shared_link: None,
        }));
    }

    // 2) Bearer token, `x-immich-session-token`, `immich_access_token` cookie, or `sessionKey` query
    let bearer = header_str(parts, "authorization")
        .and_then(|v| v.strip_prefix("Bearer ").or_else(|| v.strip_prefix("bearer ")).map(str::to_string));
    let cookie_jar = CookieJar::from_headers(&parts.headers);
    let cookie_token = cookie_jar.get(COOKIE_ACCESS_TOKEN).map(|c| c.value().to_string());
    let token = bearer
        .or_else(|| header_str(parts, HEADER_SESSION_TOKEN))
        .or(cookie_token)
        .or_else(|| query_param(parts, "sessionKey"));

    if let Some(raw_token) = token {
        let token_hash = sha256_bytes(raw_token.as_bytes());
        let mut row = sqlx::query(
            "SELECT s.id, s.user_id, s.expires_at, s.pin_expires_at, s.is_pending_sync_reset,
                    u.is_admin, u.cluster_group_id
               FROM sessions s
               JOIN users u ON u.id = s.user_id
              WHERE s.token_hash = $1
                AND u.deleted_at IS NULL
                AND (s.expires_at IS NULL OR s.expires_at > $2)",
        )
        .bind(&token_hash)
        .bind(now)
        .fetch_optional(state.db.pool())
        .await?;

        if row.is_none()
            && let Some(ref bridge) = state.legacy_bridge
            && tokio::time::timeout(
                std::time::Duration::from_secs(5),
                bridge.sync_session_by_hash(&token_hash),
            )
            .await
            .ok()
            .and_then(|r| r.ok())
            .unwrap_or(false)
        {
            row = sqlx::query(
                "SELECT s.id, s.user_id, s.expires_at, s.pin_expires_at, s.is_pending_sync_reset,
                        u.is_admin, u.cluster_group_id
                   FROM sessions s
                   JOIN users u ON u.id = s.user_id
                  WHERE s.token_hash = $1
                    AND u.deleted_at IS NULL
                    AND (s.expires_at IS NULL OR s.expires_at > $2)",
            )
            .bind(&token_hash)
            .bind(now)
            .fetch_optional(state.db.pool())
            .await?;
        }

        let Some(r) = row else {
            return Err(ApiError::Unauthorized("invalid or expired session token".into()));
        };

        return Ok(Some(Principal {
            user_id: UserId::from_uuid(r.get("user_id")),
            cluster_group_id: ClusterGroupId::from_uuid(r.get("cluster_group_id")),
            is_admin: r.get("is_admin"),
            is_service_principal: false,
            session: Some(SessionCtx {
                id: SessionId::from_uuid(r.get("id")),
                pin_expires_at: r.get::<Option<DateTime<Utc>>, _>("pin_expires_at"),
                is_pending_sync_reset: r.get("is_pending_sync_reset"),
            }),
            api_key: None,
            shared_link: None,
        }));
    }

    // 3) Shared link (`x-immich-share-key` / `key` or `x-immich-share-slug` / `slug`)
    let share_key = header_str(parts, HEADER_SHARE_KEY).or_else(|| query_param(parts, "key"));
    let share_slug = header_str(parts, HEADER_SHARE_SLUG).or_else(|| query_param(parts, "slug"));
    if share_key.is_some() || share_slug.is_some() {
        let row = if let Some(ref k) = share_key {
            let decoded = hex::decode(k).unwrap_or_else(|_| k.as_bytes().to_vec());
            sqlx::query(
                "SELECT sl.id, sl.user_id, sl.key, sl.type, sl.album_id, sl.smart_album_id, sl.memory_id,
                        sl.allow_upload, sl.allow_download, sl.show_exif, sl.show_people, sl.password_hash,
                        u.cluster_group_id
                   FROM shared_links sl
                   JOIN users u ON u.id = sl.user_id
                  WHERE sl.key = $1
                    AND u.deleted_at IS NULL
                    AND (sl.expires_at IS NULL OR sl.expires_at > $2)",
            )
            .bind(&decoded)
            .bind(now)
            .fetch_optional(state.db.pool())
            .await?
        } else {
            let slug = share_slug.unwrap_or_default();
            sqlx::query(
                "SELECT sl.id, sl.user_id, sl.key, sl.type, sl.album_id, sl.smart_album_id, sl.memory_id,
                        sl.allow_upload, sl.allow_download, sl.show_exif, sl.show_people, sl.password_hash,
                        u.cluster_group_id
                   FROM shared_links sl
                   JOIN users u ON u.id = sl.user_id
                  WHERE sl.slug = $1
                    AND u.deleted_at IS NULL
                    AND (sl.expires_at IS NULL OR sl.expires_at > $2)",
            )
            .bind(&slug)
            .bind(now)
            .fetch_optional(state.db.pool())
            .await?
        };

        let Some(r) = row else {
            return Err(ApiError::Unauthorized("invalid or expired shared link".into()));
        };

        let password_hash: Option<String> = r.get("password_hash");
        if let Some(ref pw_hash) = password_hash {
            // Password-protected link requires a cookie bound to link_id + server-side salted password_hash + key
            let link_id: Uuid = r.get("id");
            let key_bytes: Vec<u8> = r.get("key");
            let expected = shared_link_cookie_token(link_id, pw_hash, &key_bytes);
            let supplied = cookie_jar.get(COOKIE_SHARED_LINK_TOKEN).map(|c| c.value());
            if !supplied.is_some_and(|s| constant_time_eq(s.as_bytes(), expected.as_bytes())) {
                return Err(ApiError::Unauthorized("shared link requires password login".into()));
            }
        }

        let link_type_str: String = r.get("type");
        let link_type = match link_type_str.as_str() {
            "ALBUM" => SharedLinkType::Album,
            "INDIVIDUAL" => SharedLinkType::Individual,
            "SMART_ALBUM" => SharedLinkType::SmartAlbum,
            "MEMORY" => SharedLinkType::Memory,
            _ => SharedLinkType::Individual,
        };
        let owner_id = UserId::from_uuid(r.get("user_id"));

        return Ok(Some(Principal {
            user_id: owner_id,
            cluster_group_id: ClusterGroupId::from_uuid(r.get("cluster_group_id")),
            is_admin: false,
            is_service_principal: false,
            session: None,
            api_key: None,
            shared_link: Some(SharedLinkCtx {
                id: SharedLinkId::from_uuid(r.get("id")),
                owner_id,
                link_type,
                album_id: r.get::<Option<Uuid>, _>("album_id").map(AlbumId::from_uuid),
                smart_album_id: r.get::<Option<Uuid>, _>("smart_album_id").map(SmartAlbumId::from_uuid),
                memory_id: r.get::<Option<Uuid>, _>("memory_id").map(MemoryId::from_uuid),
                allow_upload: r.get("allow_upload"),
                allow_download: r.get("allow_download"),
                show_exif: r.get("show_exif"),
                show_people: r.get("show_people"),
            }),
        }));
    }

    Ok(None)
}

impl FromRequestParts<AppState> for AuthUser {
    type Rejection = HttpError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let Some(p) = resolve_principal(parts, state).await? else {
            return Err(ApiError::Unauthorized("authentication required".into()).into());
        };
        if p.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot access this endpoint".into()).into());
        }
        Ok(AuthUser(p))
    }
}

impl FromRequestParts<AppState> for AdminUser {
    type Rejection = HttpError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let AuthUser(p) = AuthUser::from_request_parts(parts, state).await?;
        require_admin(&p)?;
        Ok(AdminUser(p))
    }
}

impl FromRequestParts<AppState> for AuthOrSharedLink {
    type Rejection = HttpError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        let Some(p) = resolve_principal(parts, state).await? else {
            return Err(ApiError::Unauthorized("authentication or shared link required".into()).into());
        };
        Ok(AuthOrSharedLink(p))
    }
}

impl FromRequestParts<AppState> for OptionalAuth {
    type Rejection = HttpError;

    async fn from_request_parts(parts: &mut Parts, state: &AppState) -> Result<Self, Self::Rejection> {
        Ok(OptionalAuth(resolve_principal(parts, state).await?))
    }
}
