use async_trait::async_trait;
use chrono::{DateTime, Utc};
use immich_core::{
    AccessEvaluator, ApiResult, Clock, Permission, Principal, ResourceKind, SharedLinkType,
    SystemClock,
};
use immich_db::Db;
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ResourceCapabilities {
    pub can_read: bool,
    pub can_write: bool,
    pub can_delete: bool,
    pub can_share: bool,
    pub can_download: bool,
    pub can_upload: bool,
    pub can_comment: bool,
}

impl ResourceCapabilities {
    pub const fn full() -> Self {
        Self {
            can_read: true,
            can_write: true,
            can_delete: true,
            can_share: true,
            can_download: true,
            can_upload: true,
            can_comment: true,
        }
    }

    pub const fn read_only() -> Self {
        Self {
            can_read: true,
            can_write: false,
            can_delete: false,
            can_share: false,
            can_download: false,
            can_upload: false,
            can_comment: false,
        }
    }

    pub fn union(self, other: Self) -> Self {
        Self {
            can_read: self.can_read || other.can_read,
            can_write: self.can_write || other.can_write,
            can_delete: self.can_delete || other.can_delete,
            can_share: self.can_share || other.can_share,
            can_download: self.can_download || other.can_download,
            can_upload: self.can_upload || other.can_upload,
            can_comment: self.can_comment || other.can_comment,
        }
    }

    pub fn from_grant_row(
        role: &str,
        can_download: bool,
        can_upload: bool,
        can_comment: bool,
    ) -> Self {
        Self {
            can_read: true,
            can_write: role == "editor",
            can_delete: false,
            can_share: false,
            can_download,
            can_upload: can_upload && matches!(role, "editor" | "contributor"),
            can_comment,
        }
    }

    pub fn satisfies(self, req: RequiredCapability) -> bool {
        match req {
            RequiredCapability::Read => self.can_read,
            RequiredCapability::Write => self.can_write,
            RequiredCapability::Delete => self.can_delete,
            RequiredCapability::Share => self.can_share,
            RequiredCapability::Download => self.can_download,
            RequiredCapability::Upload => self.can_upload,
            RequiredCapability::Comment => self.can_comment,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RequiredCapability {
    Read,
    Write,
    Delete,
    Share,
    Download,
    Upload,
    Comment,
}

impl RequiredCapability {
    pub fn from_permission(permission: Permission) -> Self {
        match permission {
            Permission::AssetDownload
            | Permission::AssetFileDownload
            | Permission::TimelineDownload
            | Permission::AlbumDownload => Self::Download,

            Permission::AssetUpload
            | Permission::AlbumAssetCreate
            | Permission::MemoryAssetCreate => Self::Upload,

            Permission::ActivityCreate | Permission::ActivityUpdate | Permission::ActivityDelete => {
                Self::Comment
            }

            Permission::AssetUpdate
            | Permission::AssetEditCreate
            | Permission::AssetEditDelete
            | Permission::AssetCopy
            | Permission::AssetDerive
            | Permission::TagAsset
            | Permission::AlbumUpdate
            | Permission::AlbumAssetDelete
            | Permission::SmartAlbumUpdate
            | Permission::MemoryUpdate
            | Permission::MemoryAssetDelete
            | Permission::LibraryUpdate
            | Permission::PersonCreate
            | Permission::PersonUpdate
            | Permission::PersonMerge
            | Permission::PersonReassign
            | Permission::FaceCreate
            | Permission::FaceUpdate
            | Permission::PartnerUpdate => Self::Write,

            Permission::All
            | Permission::AssetDelete
            | Permission::AssetFileDelete
            | Permission::DuplicateDelete
            | Permission::AlbumDelete
            | Permission::SmartAlbumDelete
            | Permission::MemoryDelete
            | Permission::LibraryDelete
            | Permission::PersonDelete
            | Permission::FaceDelete
            | Permission::PartnerDelete => Self::Delete,

            Permission::AssetShare
            | Permission::AlbumShare
            | Permission::AlbumUserCreate
            | Permission::AlbumUserUpdate
            | Permission::AlbumUserDelete
            | Permission::SharedLinkCreate
            | Permission::SharedLinkUpdate
            | Permission::SharedLinkDelete
            | Permission::GrantCreate
            | Permission::GrantUpdate
            | Permission::GrantDelete
            | Permission::PartnerCreate => Self::Share,

            _ => Self::Read,
        }
    }
}

/// Unified ReBAC access evaluator backed by ownership, `resource_grants` (direct + flat
/// `user_group_members`), `v_partners`, `shared_links`, and `cluster_groups`.
#[derive(Clone)]
pub struct UnifiedAccessEvaluator {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl UnifiedAccessEvaluator {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    pub fn db(&self) -> &Db {
        &self.db
    }

    pub fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    /// Compute the effective capability matrix for a principal on a single resource.
    pub async fn effective_capabilities(
        &self,
        principal: &Principal,
        kind: ResourceKind,
        id: Uuid,
    ) -> ApiResult<ResourceCapabilities> {
        let now = self.clock.now();
        let uid = principal.user_id.into_inner();
        let cg_id = principal.cluster_group_id.into_inner();

        if let Some(ref link) = principal.shared_link {
            return self
                .shared_link_capabilities(link.id.into_inner(), kind, id, now)
                .await;
        }

        match kind {
            ResourceKind::Asset => {
                let elevated = principal.is_elevated(now);
                let row = sqlx::query(
                    "SELECT owner_id, library_id, status, visibility FROM assets WHERE id = $1",
                )
                .bind(id)
                .fetch_optional(self.db.pool())
                .await?;

                let Some(r) = row else {
                    return Ok(ResourceCapabilities::default());
                };
                let owner_id: Uuid = r.get("owner_id");
                let library_id: Option<Uuid> = r.get("library_id");
                let status: String = r.get("status");
                let visibility: String = r.get("visibility");

                if status == "deleted" {
                    return Ok(ResourceCapabilities::default());
                }
                if owner_id != uid && status == "partial" {
                    return Ok(ResourceCapabilities::default());
                }
                if visibility == "locked" && !(elevated && owner_id == uid) {
                    return Ok(ResourceCapabilities::default());
                }
                if owner_id == uid {
                    return Ok(ResourceCapabilities::full());
                }

                let mut caps = ResourceCapabilities::default();

                // Direct or group asset grant
                let asset_grants = sqlx::query(
                    "SELECT rg.role, rg.can_download, rg.can_upload, rg.can_comment
                       FROM resource_grants rg
                      WHERE rg.asset_id = $1
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                for g in asset_grants {
                    let role: String = g.get("role");
                    caps = caps.union(ResourceCapabilities::from_grant_row(
                        &role,
                        g.get("can_download"),
                        g.get("can_upload"),
                        g.get("can_comment"),
                    ));
                }

                // Album membership (album owner or active grant on album containing asset)
                let album_rows = sqlx::query(
                    "SELECT al.owner_id, rg.role, rg.can_download
                       FROM album_assets aa
                       JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL
                       LEFT JOIN resource_grants rg
                         ON rg.album_id = al.id
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )
                      WHERE aa.asset_id = $1
                        AND (al.owner_id = $2 OR rg.id IS NOT NULL)",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                for row in album_rows {
                    let al_owner: Uuid = row.get("owner_id");
                    if al_owner == uid {
                        caps.can_read = true;
                        caps.can_download = true;
                    } else {
                        caps.can_read = true;
                        let can_dl: bool = row.get("can_download");
                        caps.can_download = caps.can_download || can_dl;
                    }
                }

                // Smart album materialized membership
                let smart_rows = sqlx::query(
                    "SELECT sa.owner_id, rg.can_download
                       FROM smart_album_assets saa
                       JOIN smart_albums sa ON sa.id = saa.smart_album_id AND sa.deleted_at IS NULL
                       LEFT JOIN resource_grants rg
                         ON rg.smart_album_id = sa.id
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )
                      WHERE saa.asset_id = $1
                        AND (sa.owner_id = $2 OR rg.id IS NOT NULL)",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                for row in smart_rows {
                    let sa_owner: Uuid = row.get("owner_id");
                    caps.can_read = true;
                    if sa_owner == uid || row.get::<Option<bool>, _>("can_download").unwrap_or(false) {
                        caps.can_download = true;
                    }
                }

                // Memory membership
                let mem_rows = sqlx::query(
                    "SELECT m.owner_id, rg.can_download
                       FROM memory_assets ma
                       JOIN memories m ON m.id = ma.memory_id AND m.deleted_at IS NULL
                       LEFT JOIN resource_grants rg
                         ON rg.memory_id = m.id
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )
                      WHERE ma.asset_id = $1
                        AND (m.owner_id = $2 OR rg.id IS NOT NULL)",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                for row in mem_rows {
                    let m_owner: Uuid = row.get("owner_id");
                    caps.can_read = true;
                    if m_owner == uid || row.get::<Option<bool>, _>("can_download").unwrap_or(false) {
                        caps.can_download = true;
                    }
                }

                // Library grant
                if let Some(lib_id) = library_id {
                    let lib_rows = sqlx::query(
                        "SELECT rg.role, rg.can_download, rg.can_upload, rg.can_comment
                           FROM libraries l
                           JOIN resource_grants rg ON rg.library_id = l.id
                          WHERE l.id = $1
                            AND l.deleted_at IS NULL
                            AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                            AND (
                                rg.grantee_user_id = $2
                                OR EXISTS (
                                    SELECT 1 FROM user_group_members ugm
                                    JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                    WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                                )
                            )",
                    )
                    .bind(lib_id)
                    .bind(uid)
                    .bind(now)
                    .fetch_all(self.db.pool())
                    .await?;

                    for g in lib_rows {
                        let role: String = g.get("role");
                        caps = caps.union(ResourceCapabilities::from_grant_row(
                            &role,
                            g.get("can_download"),
                            g.get("can_upload"),
                            g.get("can_comment"),
                        ));
                    }
                }

                // Partner grant
                let partner_rows = sqlx::query(
                    "SELECT rg.can_download
                       FROM resource_grants rg
                      WHERE rg.partner_owner_id = $1
                        AND rg.grantee_user_id = $2
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)",
                )
                .bind(owner_id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                for p in partner_rows {
                    caps.can_read = true;
                    if p.get::<bool, _>("can_download") {
                        caps.can_download = true;
                    }
                }

                Ok(caps)
            }
            ResourceKind::Album => {
                self.container_capabilities(
                    "albums",
                    "album_id",
                    true,
                    id,
                    uid,
                    now,
                )
                .await
            }
            ResourceKind::SmartAlbum => {
                self.container_capabilities(
                    "smart_albums",
                    "smart_album_id",
                    true,
                    id,
                    uid,
                    now,
                )
                .await
            }
            ResourceKind::Memory => {
                self.container_capabilities(
                    "memories",
                    "memory_id",
                    true,
                    id,
                    uid,
                    now,
                )
                .await
            }
            ResourceKind::Library => {
                self.container_capabilities(
                    "libraries",
                    "library_id",
                    true,
                    id,
                    uid,
                    now,
                )
                .await
            }
            ResourceKind::PersonGroup => {
                let exists_in_cg: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
                )
                .bind(id)
                .bind(cg_id)
                .fetch_one(self.db.pool())
                .await?;

                if !exists_in_cg {
                    return Ok(ResourceCapabilities::default());
                }

                let owns_profile_or_face: bool = sqlx::query_scalar(
                    "SELECT (
                        EXISTS(SELECT 1 FROM person_profiles WHERE person_group_id = $1 AND owner_id = $2 AND cluster_group_id = $3)
                        OR EXISTS(SELECT 1 FROM asset_faces WHERE person_group_id = $1 AND owner_id = $2 AND cluster_group_id = $3 AND deleted_at IS NULL AND asset_deleted_at IS NULL)
                    )",
                )
                .bind(id)
                .bind(uid)
                .bind(cg_id)
                .fetch_one(self.db.pool())
                .await?;

                if owns_profile_or_face {
                    return Ok(ResourceCapabilities::full());
                }

                let grants = sqlx::query(
                    "SELECT rg.role, rg.can_download, rg.can_upload, rg.can_comment
                       FROM resource_grants rg
                      WHERE rg.person_group_id = $1
                        AND (rg.expires_at IS NULL OR rg.expires_at > $3)
                        AND (
                            rg.grantee_user_id = $2
                            OR EXISTS (
                                SELECT 1 FROM user_group_members ugm
                                JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL
                                WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = $2
                            )
                        )",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_all(self.db.pool())
                .await?;

                let mut caps = ResourceCapabilities::default();
                for g in grants {
                    let role: String = g.get("role");
                    caps = caps.union(ResourceCapabilities::from_grant_row(
                        &role,
                        g.get("can_download"),
                        g.get("can_upload"),
                        g.get("can_comment"),
                    ));
                }
                Ok(caps)
            }
            ResourceKind::PartnerCollection => {
                if id == uid {
                    return Ok(ResourceCapabilities::full());
                }
                let row = sqlx::query(
                    "SELECT can_download
                       FROM resource_grants
                      WHERE partner_owner_id = $1
                        AND grantee_user_id = $2
                        AND (expires_at IS NULL OR expires_at > $3)",
                )
                .bind(id)
                .bind(uid)
                .bind(now)
                .fetch_optional(self.db.pool())
                .await?;

                let Some(r) = row else {
                    return Ok(ResourceCapabilities::default());
                };
                Ok(ResourceCapabilities {
                    can_read: true,
                    can_write: true, // recipient can update partner_preferences.in_timeline
                    can_delete: false,
                    can_share: false,
                    can_download: r.get("can_download"),
                    can_upload: false,
                    can_comment: false,
                })
            }
        }
    }

    async fn shared_link_capabilities(
        &self,
        link_id: Uuid,
        kind: ResourceKind,
        resource_id: Uuid,
        now: DateTime<Utc>,
    ) -> ApiResult<ResourceCapabilities> {
        let row = sqlx::query(
            "SELECT type, album_id, smart_album_id, memory_id, allow_upload, allow_download
               FROM shared_links
              WHERE id = $1 AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(link_id)
        .bind(now)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(r) = row else {
            return Ok(ResourceCapabilities::default());
        };

        let link_type_str: String = r.get("type");
        let album_id: Option<Uuid> = r.get("album_id");
        let smart_album_id: Option<Uuid> = r.get("smart_album_id");
        let memory_id: Option<Uuid> = r.get("memory_id");
        let allow_upload: bool = r.get("allow_upload");
        let allow_download: bool = r.get("allow_download");

        let link_caps = ResourceCapabilities {
            can_read: true,
            can_write: false,
            can_delete: false,
            can_share: false,
            can_download: allow_download,
            can_upload: allow_upload,
            can_comment: false,
        };

        let allowed = match (kind, link_type_str.as_str()) {
            (ResourceKind::Album, "ALBUM") => {
                if album_id == Some(resource_id) {
                    sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM albums WHERE id = $1 AND deleted_at IS NULL)",
                    )
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            (ResourceKind::SmartAlbum, "SMART_ALBUM") => {
                if smart_album_id == Some(resource_id) {
                    sqlx::query_scalar(
                        "SELECT EXISTS(
                            SELECT 1 FROM smart_albums
                             WHERE id = $1 AND deleted_at IS NULL AND evaluation_mode = 'materialized'
                        )",
                    )
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            (ResourceKind::Memory, "MEMORY") => {
                if memory_id == Some(resource_id) {
                    sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM memories WHERE id = $1 AND deleted_at IS NULL)",
                    )
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            (ResourceKind::Asset, "ALBUM") => {
                if let Some(aid) = album_id {
                    sqlx::query_scalar(
                        "SELECT EXISTS(
                            SELECT 1 FROM album_assets aa
                            JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL
                            JOIN assets a ON a.id = aa.asset_id
                            WHERE aa.album_id = $1
                              AND aa.asset_id = $2
                              AND a.status NOT IN ('partial','deleted')
                              AND a.visibility <> 'locked'
                        )",
                    )
                    .bind(aid)
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            (ResourceKind::Asset, "INDIVIDUAL") => {
                sqlx::query_scalar(
                    "SELECT EXISTS(
                        SELECT 1 FROM shared_link_assets sla
                        JOIN assets a ON a.id = sla.asset_id
                        WHERE sla.shared_link_id = $1
                          AND sla.asset_id = $2
                          AND a.status NOT IN ('partial','deleted')
                          AND a.visibility <> 'locked'
                    )",
                )
                .bind(link_id)
                .bind(resource_id)
                .fetch_one(self.db.pool())
                .await?
            }
            (ResourceKind::Asset, "SMART_ALBUM") => {
                if let Some(said) = smart_album_id {
                    sqlx::query_scalar(
                        "SELECT EXISTS(
                            SELECT 1 FROM smart_album_assets saa
                            JOIN smart_albums sa ON sa.id = saa.smart_album_id
                             AND sa.deleted_at IS NULL
                             AND sa.evaluation_mode = 'materialized'
                            JOIN assets a ON a.id = saa.asset_id
                            WHERE saa.smart_album_id = $1
                              AND saa.asset_id = $2
                              AND a.status NOT IN ('partial','deleted')
                              AND a.visibility <> 'locked'
                        )",
                    )
                    .bind(said)
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            (ResourceKind::Asset, "MEMORY") => {
                if let Some(mid) = memory_id {
                    sqlx::query_scalar(
                        "SELECT EXISTS(
                            SELECT 1 FROM memory_assets ma
                            JOIN memories m ON m.id = ma.memory_id AND m.deleted_at IS NULL
                            JOIN assets a ON a.id = ma.asset_id
                            WHERE ma.memory_id = $1
                              AND ma.asset_id = $2
                              AND a.status NOT IN ('partial','deleted')
                              AND a.visibility <> 'locked'
                        )",
                    )
                    .bind(mid)
                    .bind(resource_id)
                    .fetch_one(self.db.pool())
                    .await?
                } else {
                    false
                }
            }
            _ => false,
        };

        if allowed {
            Ok(link_caps)
        } else {
            Ok(ResourceCapabilities::default())
        }
    }

    async fn container_capabilities(
        &self,
        table: &'static str,
        grant_col: &'static str,
        has_deleted_at: bool,
        id: Uuid,
        uid: Uuid,
        now: DateTime<Utc>,
    ) -> ApiResult<ResourceCapabilities> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new("SELECT owner_id FROM ");
        qb.push(table).push(" WHERE id = ").push_bind(id);
        if has_deleted_at {
            qb.push(" AND deleted_at IS NULL");
        }
        let owner_id: Option<Uuid> = qb.build_query_scalar().fetch_optional(self.db.pool()).await?;
        let Some(owner_id) = owner_id else {
            return Ok(ResourceCapabilities::default());
        };
        if owner_id == uid {
            return Ok(ResourceCapabilities::full());
        }

        let mut gqb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT rg.role, rg.can_download, rg.can_upload, rg.can_comment FROM resource_grants rg WHERE rg.",
        );
        gqb.push(grant_col)
            .push(" = ")
            .push_bind(id)
            .push(" AND (rg.expires_at IS NULL OR rg.expires_at > ")
            .push_bind(now)
            .push(
                ") AND (rg.grantee_user_id = ",
            )
            .push_bind(uid)
            .push(
                " OR EXISTS (SELECT 1 FROM user_group_members ugm JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = ",
            )
            .push_bind(uid)
            .push("))");

        let rows = gqb.build().fetch_all(self.db.pool()).await?;
        let mut caps = ResourceCapabilities::default();
        for g in rows {
            let role: String = g.get("role");
            caps = caps.union(ResourceCapabilities::from_grant_row(
                &role,
                g.get("can_download"),
                g.get("can_upload"),
                g.get("can_comment"),
            ));
        }
        Ok(caps)
    }

    fn push_grant_capability_sql(qb: &mut QueryBuilder<Postgres>, req: RequiredCapability) {
        match req {
            RequiredCapability::Read => {}
            RequiredCapability::Write => {
                qb.push(" AND rg.role = 'editor'");
            }
            RequiredCapability::Delete | RequiredCapability::Share => {
                qb.push(" AND FALSE");
            }
            RequiredCapability::Download => {
                qb.push(" AND rg.can_download = true");
            }
            RequiredCapability::Upload => {
                qb.push(" AND rg.can_upload = true AND rg.role IN ('editor','contributor')");
            }
            RequiredCapability::Comment => {
                qb.push(" AND rg.can_comment = true");
            }
        }
    }

    fn push_active_grantee_sql(
        qb: &mut QueryBuilder<Postgres>,
        uid: Uuid,
        now: DateTime<Utc>,
    ) {
        qb.push(" (rg.expires_at IS NULL OR rg.expires_at > ")
            .push_bind(now)
            .push(") AND (rg.grantee_user_id = ")
            .push_bind(uid)
            .push(" OR EXISTS (SELECT 1 FROM user_group_members ugm JOIN user_groups ug ON ug.id = ugm.group_id AND ug.deleted_at IS NULL WHERE ugm.group_id = rg.grantee_group_id AND ugm.user_id = ")
            .push_bind(uid)
            .push("))");
    }

    async fn allowed_shared_link_ids(
        &self,
        link_id: Uuid,
        link_type: SharedLinkType,
        kind: ResourceKind,
        req: RequiredCapability,
        ids: &[Uuid],
        now: DateTime<Utc>,
    ) -> ApiResult<HashSet<Uuid>> {
        let row = sqlx::query(
            "SELECT album_id, smart_album_id, memory_id, allow_upload, allow_download
               FROM shared_links
              WHERE id = $1 AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(link_id)
        .bind(now)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(r) = row else {
            return Ok(HashSet::new());
        };
        let allow_upload: bool = r.get("allow_upload");
        let allow_download: bool = r.get("allow_download");
        let cap_ok = match req {
            RequiredCapability::Read => true,
            RequiredCapability::Download => allow_download,
            RequiredCapability::Upload => allow_upload,
            RequiredCapability::Write
            | RequiredCapability::Delete
            | RequiredCapability::Share
            | RequiredCapability::Comment => false,
        };
        if !cap_ok {
            return Ok(HashSet::new());
        }

        let album_id: Option<Uuid> = r.get("album_id");
        let smart_album_id: Option<Uuid> = r.get("smart_album_id");
        let memory_id: Option<Uuid> = r.get("memory_id");

        let rows: Vec<Uuid> = match (kind, link_type) {
            (ResourceKind::Album, SharedLinkType::Album) => {
                let Some(aid) = album_id else {
                    return Ok(HashSet::new());
                };
                if !ids.contains(&aid) {
                    return Ok(HashSet::new());
                }
                sqlx::query_scalar(
                    "SELECT id FROM albums WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(aid)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::SmartAlbum, SharedLinkType::SmartAlbum) => {
                let Some(said) = smart_album_id else {
                    return Ok(HashSet::new());
                };
                if !ids.contains(&said) {
                    return Ok(HashSet::new());
                }
                sqlx::query_scalar(
                    "SELECT id FROM smart_albums
                      WHERE id = $1 AND deleted_at IS NULL AND evaluation_mode = 'materialized'",
                )
                .bind(said)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::Memory, SharedLinkType::Memory) => {
                let Some(mid) = memory_id else {
                    return Ok(HashSet::new());
                };
                if !ids.contains(&mid) {
                    return Ok(HashSet::new());
                }
                sqlx::query_scalar(
                    "SELECT id FROM memories WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(mid)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::Asset, SharedLinkType::Album) => {
                let Some(aid) = album_id else {
                    return Ok(HashSet::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id
                       FROM album_assets aa
                       JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL
                       JOIN assets a ON a.id = aa.asset_id
                      WHERE aa.album_id = $1
                        AND aa.asset_id = ANY($2)
                        AND a.status NOT IN ('partial','deleted')
                        AND a.visibility <> 'locked'",
                )
                .bind(aid)
                .bind(ids)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::Asset, SharedLinkType::Individual) => {
                sqlx::query_scalar(
                    "SELECT a.id
                       FROM shared_link_assets sla
                       JOIN assets a ON a.id = sla.asset_id
                      WHERE sla.shared_link_id = $1
                        AND sla.asset_id = ANY($2)
                        AND a.status NOT IN ('partial','deleted')
                        AND a.visibility <> 'locked'",
                )
                .bind(link_id)
                .bind(ids)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::Asset, SharedLinkType::SmartAlbum) => {
                let Some(said) = smart_album_id else {
                    return Ok(HashSet::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id
                       FROM smart_album_assets saa
                       JOIN smart_albums sa ON sa.id = saa.smart_album_id
                        AND sa.deleted_at IS NULL
                        AND sa.evaluation_mode = 'materialized'
                       JOIN assets a ON a.id = saa.asset_id
                      WHERE saa.smart_album_id = $1
                        AND saa.asset_id = ANY($2)
                        AND a.status NOT IN ('partial','deleted')
                        AND a.visibility <> 'locked'",
                )
                .bind(said)
                .bind(ids)
                .fetch_all(self.db.pool())
                .await?
            }
            (ResourceKind::Asset, SharedLinkType::Memory) => {
                let Some(mid) = memory_id else {
                    return Ok(HashSet::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id
                       FROM memory_assets ma
                       JOIN memories m ON m.id = ma.memory_id AND m.deleted_at IS NULL
                       JOIN assets a ON a.id = ma.asset_id
                      WHERE ma.memory_id = $1
                        AND ma.asset_id = ANY($2)
                        AND a.status NOT IN ('partial','deleted')
                        AND a.visibility <> 'locked'",
                )
                .bind(mid)
                .bind(ids)
                .fetch_all(self.db.pool())
                .await?
            }
            _ => Vec::new(),
        };

        Ok(rows.into_iter().collect())
    }
}

#[async_trait]
impl AccessEvaluator for UnifiedAccessEvaluator {
    async fn allowed_ids(
        &self,
        principal: &Principal,
        kind: ResourceKind,
        permission: Permission,
        ids: &[Uuid],
    ) -> ApiResult<HashSet<Uuid>> {
        if ids.is_empty() {
            return Ok(HashSet::new());
        }
        let now = self.clock.now();
        let req = RequiredCapability::from_permission(permission);

        if let Some(ref link) = principal.shared_link {
            return self
                .allowed_shared_link_ids(
                    link.id.into_inner(),
                    link.link_type,
                    kind,
                    req,
                    ids,
                    now,
                )
                .await;
        }

        if !principal.has_permission(permission) {
            return Ok(HashSet::new());
        }

        let uid = principal.user_id.into_inner();
        let cg_id = principal.cluster_group_id.into_inner();
        let elevated = principal.is_elevated(now);

        match kind {
            ResourceKind::Asset => {
                let mut qb: QueryBuilder<Postgres> =
                    QueryBuilder::new("SELECT a.id FROM assets a WHERE a.id = ANY(");
                qb.push_bind(ids.to_vec())
                    .push(") AND a.status <> 'deleted'");

                // Locked-asset exclusion: NEVER visible unless PIN-elevated owner!
                if elevated {
                    qb.push(" AND (a.visibility <> 'locked' OR a.owner_id = ")
                        .push_bind(uid)
                        .push(")");
                } else {
                    qb.push(" AND a.visibility <> 'locked'");
                }

                // Ownership always satisfies every capability
                qb.push(" AND (a.owner_id = ").push_bind(uid);

                // Non-owner paths require status <> 'partial'
                qb.push(" OR (a.status <> 'partial' AND (");

                // 1) Direct/group asset grant
                qb.push("EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.asset_id = a.id AND ");
                Self::push_active_grantee_sql(&mut qb, uid, now);
                Self::push_grant_capability_sql(&mut qb, req);
                qb.push(")");

                // 2) Album, SmartAlbum, Memory, Library, Partner paths
                if matches!(req, RequiredCapability::Read | RequiredCapability::Download) {
                    // Album membership
                    qb.push(" OR EXISTS (SELECT 1 FROM album_assets aa JOIN albums al ON al.id = aa.album_id AND al.deleted_at IS NULL WHERE aa.asset_id = a.id AND (al.owner_id = ")
                        .push_bind(uid)
                        .push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.album_id = al.id AND ");
                    Self::push_active_grantee_sql(&mut qb, uid, now);
                    if req == RequiredCapability::Download {
                        qb.push(" AND rg.can_download = true");
                    }
                    qb.push(")))");

                    // Smart album materialized membership
                    qb.push(" OR EXISTS (SELECT 1 FROM smart_album_assets saa JOIN smart_albums sa ON sa.id = saa.smart_album_id AND sa.deleted_at IS NULL WHERE saa.asset_id = a.id AND (sa.owner_id = ")
                        .push_bind(uid)
                        .push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.smart_album_id = sa.id AND ");
                    Self::push_active_grantee_sql(&mut qb, uid, now);
                    if req == RequiredCapability::Download {
                        qb.push(" AND rg.can_download = true");
                    }
                    qb.push(")))");

                    // Memory membership
                    qb.push(" OR EXISTS (SELECT 1 FROM memory_assets ma JOIN memories m ON m.id = ma.memory_id AND m.deleted_at IS NULL WHERE ma.asset_id = a.id AND (m.owner_id = ")
                        .push_bind(uid)
                        .push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.memory_id = m.id AND ");
                    Self::push_active_grantee_sql(&mut qb, uid, now);
                    if req == RequiredCapability::Download {
                        qb.push(" AND rg.can_download = true");
                    }
                    qb.push(")))");

                    // Partner sharing (respecting expires_at and can_download)
                    qb.push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.partner_owner_id = a.owner_id AND rg.grantee_user_id = ")
                        .push_bind(uid)
                        .push(" AND (rg.expires_at IS NULL OR rg.expires_at > ")
                        .push_bind(now)
                        .push(")");
                    if req == RequiredCapability::Download {
                        qb.push(" AND rg.can_download = true");
                    }
                    qb.push(")");
                }

                // Library grant (Read, Download, Write, Upload, Comment)
                qb.push(" OR (a.library_id IS NOT NULL AND EXISTS (SELECT 1 FROM libraries l JOIN resource_grants rg ON rg.library_id = l.id WHERE l.id = a.library_id AND l.deleted_at IS NULL AND ");
                Self::push_active_grantee_sql(&mut qb, uid, now);
                Self::push_grant_capability_sql(&mut qb, req);
                qb.push("))");

                qb.push(")))");

                let rows: Vec<Uuid> = qb.build_query_scalar().fetch_all(self.db.pool()).await?;
                Ok(rows.into_iter().collect())
            }
            ResourceKind::Album => {
                self.allowed_container_ids("albums", "album_id", uid, req, ids, now)
                    .await
            }
            ResourceKind::SmartAlbum => {
                self.allowed_container_ids("smart_albums", "smart_album_id", uid, req, ids, now)
                    .await
            }
            ResourceKind::Memory => {
                self.allowed_container_ids("memories", "memory_id", uid, req, ids, now)
                    .await
            }
            ResourceKind::Library => {
                self.allowed_container_ids("libraries", "library_id", uid, req, ids, now)
                    .await
            }
            ResourceKind::PersonGroup => {
                let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
                    "SELECT pg.id FROM person_groups pg WHERE pg.id = ANY(",
                );
                qb.push_bind(ids.to_vec())
                    .push(") AND pg.cluster_group_id = ")
                    .push_bind(cg_id)
                    .push(" AND (")
                    .push("EXISTS (SELECT 1 FROM person_profiles pp WHERE pp.person_group_id = pg.id AND pp.owner_id = ")
                    .push_bind(uid)
                    .push(" AND pp.cluster_group_id = ")
                    .push_bind(cg_id)
                    .push(") OR EXISTS (SELECT 1 FROM asset_faces af WHERE af.person_group_id = pg.id AND af.owner_id = ")
                    .push_bind(uid)
                    .push(" AND af.cluster_group_id = ")
                    .push_bind(cg_id)
                    .push(" AND af.deleted_at IS NULL AND af.asset_deleted_at IS NULL)")
                    .push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.person_group_id = pg.id AND ");
                Self::push_active_grantee_sql(&mut qb, uid, now);
                Self::push_grant_capability_sql(&mut qb, req);
                qb.push("))");

                let rows: Vec<Uuid> = qb.build_query_scalar().fetch_all(self.db.pool()).await?;
                Ok(rows.into_iter().collect())
            }
            ResourceKind::PartnerCollection => {
                let mut allowed = HashSet::new();
                for &partner_owner_id in ids {
                    if partner_owner_id == uid {
                        allowed.insert(partner_owner_id);
                        continue;
                    }
                    let caps = self
                        .effective_capabilities(
                            principal,
                            ResourceKind::PartnerCollection,
                            partner_owner_id,
                        )
                        .await?;
                    if caps.satisfies(req) {
                        allowed.insert(partner_owner_id);
                    }
                }
                Ok(allowed)
            }
        }
    }
}

impl UnifiedAccessEvaluator {
    async fn allowed_container_ids(
        &self,
        table: &'static str,
        grant_col: &'static str,
        uid: Uuid,
        req: RequiredCapability,
        ids: &[Uuid],
        now: DateTime<Utc>,
    ) -> ApiResult<HashSet<Uuid>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new("SELECT r.id FROM ");
        qb.push(table)
            .push(" r WHERE r.id = ANY(")
            .push_bind(ids.to_vec())
            .push(") AND r.deleted_at IS NULL AND (r.owner_id = ")
            .push_bind(uid)
            .push(" OR EXISTS (SELECT 1 FROM resource_grants rg WHERE rg.")
            .push(grant_col)
            .push(" = r.id AND ");
        Self::push_active_grantee_sql(&mut qb, uid, now);
        Self::push_grant_capability_sql(&mut qb, req);
        qb.push("))");

        let rows: Vec<Uuid> = qb.build_query_scalar().fetch_all(self.db.pool()).await?;
        Ok(rows.into_iter().collect())
    }
}
