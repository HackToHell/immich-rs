use crate::generated_enums::Permission;
use crate::ids::{AlbumId, ApiKeyId, ClusterGroupId, MemoryId, SessionId, SharedLinkId, SmartAlbumId, UserId};
use crate::domain_enums::SharedLinkType;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashSet;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionCtx {
    pub id: SessionId,
    pub pin_expires_at: Option<DateTime<Utc>>,
    pub is_pending_sync_reset: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ApiKeyCtx {
    pub id: ApiKeyId,
    pub permissions: HashSet<Permission>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SharedLinkCtx {
    pub id: SharedLinkId,
    pub owner_id: UserId,
    pub link_type: SharedLinkType,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    pub allow_upload: bool,
    pub allow_download: bool,
    pub show_exif: bool,
    pub show_people: bool,
}

/// Authenticated principal attached to every request and passed to AccessEvaluator / AssetScope.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Principal {
    pub user_id: UserId,
    pub cluster_group_id: ClusterGroupId,
    pub is_admin: bool,
    pub is_service_principal: bool,
    pub session: Option<SessionCtx>,
    pub api_key: Option<ApiKeyCtx>,
    pub shared_link: Option<SharedLinkCtx>,
}

impl Principal {
    /// Non-elevated service principal (used by Smart Albums, Workflows, and background jobs).
    /// NEVER has PIN elevation, so locked vault assets can never surface.
    pub fn service_for_user(user_id: UserId, cluster_group_id: ClusterGroupId) -> Self {
        Self {
            user_id,
            cluster_group_id,
            is_admin: false,
            is_service_principal: true,
            session: None,
            api_key: None,
            shared_link: None,
        }
    }

    /// True ONLY when this principal holds an active, non-expired PIN unlock session.
    /// Service principals, API keys, and shared links are NEVER elevated.
    pub fn is_elevated(&self, now: DateTime<Utc>) -> bool {
        if self.is_service_principal || self.shared_link.is_some() || self.api_key.is_some() {
            return false;
        }
        self.session
            .as_ref()
            .and_then(|s| s.pin_expires_at)
            .is_some_and(|exp| exp > now)
    }

    pub fn is_shared_link(&self) -> bool {
        self.shared_link.is_some()
    }

    pub fn has_permission(&self, perm: Permission) -> bool {
        if self.shared_link.is_some() {
            return false;
        }
        if let Some(ref key) = self.api_key {
            return key.permissions.contains(&Permission::All) || key.permissions.contains(&perm);
        }
        // Interactive sessions & service principals hold standard user permissions;
        // admin-only endpoints separately enforce `self.is_admin`.
        true
    }

    pub fn show_exif(&self) -> bool {
        self.shared_link.as_ref().is_none_or(|l| l.show_exif)
    }

    pub fn show_people(&self) -> bool {
        self.shared_link.as_ref().is_none_or(|l| l.show_people)
    }
}
