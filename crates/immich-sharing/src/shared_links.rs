use crate::access::UnifiedAccessEvaluator;
use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{PasswordHasher, PasswordVerifier};
use argon2::Argon2;
use chrono::{DateTime, Utc};
use immich_core::{
    AccessEvaluator, AlbumId, ApiError, ApiResult, AssetId, Clock, MemoryId, Permission, Principal,
    ResourceKind, SharedLinkId, SharedLinkResponseDto, SharedLinkType, SmartAlbumId, SystemClock,
    UserId,
};
use immich_db::Db;
use rand::Rng;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateSharedLinkRequest {
    #[serde(rename = "type")]
    pub link_type: SharedLinkType,
    pub album_id: Option<AlbumId>,
    pub smart_album_id: Option<SmartAlbumId>,
    pub memory_id: Option<MemoryId>,
    #[serde(default)]
    pub asset_ids: Vec<AssetId>,
    pub description: Option<String>,
    pub password: Option<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub allow_upload: Option<bool>,
    pub allow_download: Option<bool>,
    pub show_exif: Option<bool>,
    pub show_people: Option<bool>,
    pub slug: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateSharedLinkRequest {
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub description: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub password: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub expires_at: Option<Option<DateTime<Utc>>>,
    pub allow_upload: Option<bool>,
    pub allow_download: Option<bool>,
    pub show_exif: Option<bool>,
    pub show_people: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub slug: Option<Option<String>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SharedLinkAuthResult {
    pub link: SharedLinkResponseDto,
    pub password_required: bool,
    pub authenticated: bool,
    pub asset_ids: Vec<AssetId>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct SharedLinkService {
    db: Db,
    access: UnifiedAccessEvaluator,
    clock: Arc<dyn Clock>,
}

impl SharedLinkService {
    pub fn new(db: Db) -> Self {
        Self {
            access: UnifiedAccessEvaluator::new(db.clone()),
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self {
            access: UnifiedAccessEvaluator::with_clock(db.clone(), clock.clone()),
            db,
            clock,
        }
    }

    pub async fn create(
        &self,
        principal: &Principal,
        req: CreateSharedLinkRequest,
    ) -> ApiResult<SharedLinkResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot create shared links".into(),
            ));
        }

        let caller = principal.user_id.into_inner();

        // Validate strict type-to-target invariant
        match req.link_type {
            SharedLinkType::Album => {
                let Some(aid) = req.album_id else {
                    return Err(ApiError::BadRequest(
                        "albumId is required for ALBUM shared links".into(),
                    ));
                };
                if req.smart_album_id.is_some() || req.memory_id.is_some() {
                    return Err(ApiError::BadRequest(
                        "invalid target fields for ALBUM shared link".into(),
                    ));
                }
                let allowed = self
                    .access
                    .check_access(
                        principal,
                        ResourceKind::Album,
                        Permission::AlbumShare,
                        aid.into_inner(),
                    )
                    .await?;
                if !allowed {
                    return Err(ApiError::Forbidden("no share access to album".into()));
                }
            }
            SharedLinkType::Individual => {
                if req.album_id.is_some() || req.smart_album_id.is_some() || req.memory_id.is_some() {
                    return Err(ApiError::BadRequest(
                        "INDIVIDUAL shared links cannot target album/smartAlbum/memory".into(),
                    ));
                }
            }
            SharedLinkType::SmartAlbum => {
                let Some(said) = req.smart_album_id else {
                    return Err(ApiError::BadRequest(
                        "smartAlbumId is required for SMART_ALBUM shared links".into(),
                    ));
                };
                if req.album_id.is_some() || req.memory_id.is_some() {
                    return Err(ApiError::BadRequest(
                        "invalid target fields for SMART_ALBUM shared link".into(),
                    ));
                }
                let row = sqlx::query(
                    "SELECT owner_id, evaluation_mode FROM smart_albums WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(said.into_inner())
                .fetch_optional(self.db.pool())
                .await?;
                let Some(r) = row else {
                    return Err(ApiError::NotFound("smart album not found".into()));
                };
                if r.get::<Uuid, _>("owner_id") != caller {
                    return Err(ApiError::Forbidden("not smart album owner".into()));
                }
                if r.get::<String, _>("evaluation_mode") == "live" {
                    return Err(ApiError::BadRequest(
                        "shared links cannot target live smart albums".into(),
                    ));
                }
            }
            SharedLinkType::Memory => {
                let Some(mid) = req.memory_id else {
                    return Err(ApiError::BadRequest(
                        "memoryId is required for MEMORY shared links".into(),
                    ));
                };
                if req.album_id.is_some() || req.smart_album_id.is_some() {
                    return Err(ApiError::BadRequest(
                        "invalid target fields for MEMORY shared link".into(),
                    ));
                }
                let owner: Option<Uuid> = sqlx::query_scalar(
                    "SELECT owner_id FROM memories WHERE id = $1 AND deleted_at IS NULL",
                )
                .bind(mid.into_inner())
                .fetch_optional(self.db.pool())
                .await?;
                match owner {
                    Some(o) if o == caller => {}
                    Some(_) => return Err(ApiError::Forbidden("not memory owner".into())),
                    None => return Err(ApiError::NotFound("memory not found".into())),
                }
            }
        }

        if let Some(ref slug) = req.slug {
            validate_slug(slug)?;
        }

        let valid_individual_assets: Vec<Uuid> = if req.link_type == SharedLinkType::Individual
            && !req.asset_ids.is_empty()
        {
            self.validate_individual_assets(principal, &req.asset_ids)
                .await?
        } else {
            Vec::new()
        };

        let password_hash = match req.password.as_deref().map(str::trim) {
            Some(pw) if !pw.is_empty() => Some(hash_link_password(pw)?),
            _ => None,
        };

        let mut key_bytes = [0u8; 32];
        rand::rng().fill_bytes(&mut key_bytes);
        let id = SharedLinkId::new();

        let mut tx = self.db.begin().await?;
        let row = sqlx::query(
            "INSERT INTO shared_links (
                id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                description, password_hash, expires_at, allow_upload, allow_download, show_exif, show_people
             ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
             RETURNING id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                       description, expires_at, allow_upload, allow_download, show_exif, show_people, created_at",
        )
        .bind(id.into_inner())
        .bind(caller)
        .bind(key_bytes.as_slice())
        .bind(req.slug.as_deref())
        .bind(req.link_type.as_str())
        .bind(req.album_id.map(|a| a.into_inner()))
        .bind(req.smart_album_id.map(|s| s.into_inner()))
        .bind(req.memory_id.map(|m| m.into_inner()))
        .bind(req.description.as_deref())
        .bind(password_hash.as_deref())
        .bind(req.expires_at)
        .bind(req.allow_upload.unwrap_or(false))
        .bind(req.allow_download.unwrap_or(true))
        .bind(req.show_exif.unwrap_or(true))
        .bind(req.show_people.unwrap_or(false))
        .fetch_one(tx.as_conn())
        .await
        .map_err(map_shared_link_err)?;

        if !valid_individual_assets.is_empty() {
            sqlx::query(
                "INSERT INTO shared_link_assets (shared_link_id, asset_id)
                 SELECT $1, aid FROM UNNEST($2::uuid[]) AS aid
                 ON CONFLICT DO NOTHING",
            )
            .bind(id.into_inner())
            .bind(&valid_individual_assets)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        Ok(shared_link_dto_from_row(&row))
    }

    pub async fn get_by_id(
        &self,
        principal: &Principal,
        id: SharedLinkId,
    ) -> ApiResult<SharedLinkResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot inspect link definitions by id".into(),
            ));
        }

        let row = sqlx::query(
            "SELECT id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                    description, expires_at, allow_upload, allow_download, show_exif, show_people, created_at
               FROM shared_links
              WHERE id = $1 AND user_id = $2",
        )
        .bind(id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("shared link not found".into()));
        };
        Ok(shared_link_dto_from_row(&row))
    }

    /// Resolve a public shared link by hex `key` or `slug`, checking expiry and verifying password via Argon2.
    pub async fn login_by_key_or_slug(
        &self,
        key_or_slug: &str,
        password: Option<&str>,
    ) -> ApiResult<SharedLinkAuthResult> {
        let now = self.clock.now();
        let row = if let Ok(key_bytes) = hex::decode(key_or_slug) {
            sqlx::query(
                "SELECT id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                        description, password_hash, expires_at, allow_upload, allow_download, show_exif, show_people, created_at
                   FROM shared_links
                  WHERE key = $1 OR slug = $2",
            )
            .bind(key_bytes)
            .bind(key_or_slug)
            .fetch_optional(self.db.pool())
            .await?
        } else {
            sqlx::query(
                "SELECT id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                        description, password_hash, expires_at, allow_upload, allow_download, show_exif, show_people, created_at
                   FROM shared_links
                  WHERE slug = $1",
            )
            .bind(key_or_slug)
            .fetch_optional(self.db.pool())
            .await?
        };

        let Some(row) = row else {
            return Err(ApiError::NotFound("shared link not found".into()));
        };

        let expires_at: Option<DateTime<Utc>> = row.get("expires_at");
        if expires_at.is_some_and(|exp| exp <= now) {
            return Err(ApiError::NotFound("shared link expired".into()));
        }

        let password_hash: Option<String> = row.get("password_hash");
        let dto = shared_link_dto_from_row(&row);

        if let Some(hash) = password_hash {
            match password {
                None => {
                    return Ok(SharedLinkAuthResult {
                        link: dto,
                        password_required: true,
                        authenticated: false,
                        asset_ids: Vec::new(),
                    });
                }
                Some(pw) => {
                    if !verify_link_password(pw, &hash) {
                        return Err(ApiError::Unauthorized(
                            "invalid shared link password".into(),
                        ));
                    }
                }
            }
        }

        let asset_ids = self.resolve_link_asset_ids(&dto).await?;
        Ok(SharedLinkAuthResult {
            link: dto,
            password_required: false,
            authenticated: true,
            asset_ids,
        })
    }

    /// List caller's shared links. When `legacy_only = true`, enforces `SharedLinkType::is_legacy()`
    /// (`ALBUM | INDIVIDUAL`) so v3.4.2 clients never receive 2027 `SMART_ALBUM` / `MEMORY` links.
    pub async fn list(
        &self,
        principal: &Principal,
        album_id: Option<AlbumId>,
        legacy_only: bool,
    ) -> ApiResult<Vec<SharedLinkResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot list shared links".into(),
            ));
        }

        let rows = sqlx::query(
            "SELECT id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                    description, expires_at, allow_upload, allow_download, show_exif, show_people, created_at
               FROM shared_links
              WHERE user_id = $1
                AND ($2::uuid IS NULL OR album_id = $2)
              ORDER BY created_at DESC",
        )
        .bind(principal.user_id.into_inner())
        .bind(album_id.map(|a| a.into_inner()))
        .fetch_all(self.db.pool())
        .await?;

        let mut links: Vec<SharedLinkResponseDto> =
            rows.iter().map(shared_link_dto_from_row).collect();
        if legacy_only {
            links.retain(|l| l.link_type.is_legacy());
        }
        Ok(links)
    }

    pub async fn update(
        &self,
        principal: &Principal,
        id: SharedLinkId,
        req: UpdateSharedLinkRequest,
    ) -> ApiResult<SharedLinkResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot update shared links".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let existing = sqlx::query(
            "SELECT id, user_id, description, password_hash, expires_at, allow_upload,
                    allow_download, show_exif, show_people, slug
               FROM shared_links
              WHERE id = $1
              FOR UPDATE",
        )
        .bind(id.into_inner())
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("shared link not found".into()));
        };
        if row.get::<Uuid, _>("user_id") != principal.user_id.into_inner() {
            return Err(ApiError::Forbidden("not shared link owner".into()));
        }

        let description: Option<String> = match req.description {
            Some(v) => v,
            None => row.get("description"),
        };
        let password_hash: Option<String> = match req.password {
            Some(Some(pw)) if !pw.trim().is_empty() => Some(hash_link_password(pw.trim())?),
            Some(_) => None,
            None => row.get("password_hash"),
        };
        let expires_at: Option<DateTime<Utc>> = match req.expires_at {
            Some(v) => v,
            None => row.get("expires_at"),
        };
        let slug: Option<String> = match req.slug {
            Some(Some(s)) => {
                validate_slug(&s)?;
                Some(s)
            }
            Some(None) => None,
            None => row.get("slug"),
        };

        let updated = sqlx::query(
            "UPDATE shared_links
                SET description = $2,
                    password_hash = $3,
                    expires_at = $4,
                    allow_upload = $5,
                    allow_download = $6,
                    show_exif = $7,
                    show_people = $8,
                    slug = $9,
                    updated_at = clock_timestamp()
              WHERE id = $1
             RETURNING id, user_id, key, slug, type, album_id, smart_album_id, memory_id,
                       description, expires_at, allow_upload, allow_download, show_exif, show_people, created_at",
        )
        .bind(id.into_inner())
        .bind(description)
        .bind(password_hash)
        .bind(expires_at)
        .bind(req.allow_upload.unwrap_or_else(|| row.get("allow_upload")))
        .bind(req.allow_download.unwrap_or_else(|| row.get("allow_download")))
        .bind(req.show_exif.unwrap_or_else(|| row.get("show_exif")))
        .bind(req.show_people.unwrap_or_else(|| row.get("show_people")))
        .bind(slug)
        .fetch_one(tx.as_conn())
        .await
        .map_err(map_shared_link_err)?;

        tx.commit().await?;
        Ok(shared_link_dto_from_row(&updated))
    }

    pub async fn delete(&self, principal: &Principal, id: SharedLinkId) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot delete shared links".into(),
            ));
        }

        let res = sqlx::query("DELETE FROM shared_links WHERE id = $1 AND user_id = $2")
            .bind(id.into_inner())
            .bind(principal.user_id.into_inner())
            .execute(self.db.pool())
            .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("shared link not found".into()));
        }
        Ok(())
    }

    pub async fn add_assets(
        &self,
        principal: &Principal,
        id: SharedLinkId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AssetId>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot mutate link assets".into(),
            ));
        }

        let row = sqlx::query("SELECT user_id, type FROM shared_links WHERE id = $1")
            .bind(id.into_inner())
            .fetch_optional(self.db.pool())
            .await?;
        let Some(row) = row else {
            return Err(ApiError::NotFound("shared link not found".into()));
        };
        if row.get::<Uuid, _>("user_id") != principal.user_id.into_inner() {
            return Err(ApiError::Forbidden("not shared link owner".into()));
        }
        if row.get::<String, _>("type") != "INDIVIDUAL" {
            return Err(ApiError::BadRequest(
                "assets can only be added to INDIVIDUAL shared links".into(),
            ));
        }

        let valid = self.validate_individual_assets(principal, asset_ids).await?;
        if !valid.is_empty() {
            sqlx::query(
                "INSERT INTO shared_link_assets (shared_link_id, asset_id)
                 SELECT $1, aid FROM UNNEST($2::uuid[]) AS aid
                 ON CONFLICT DO NOTHING",
            )
            .bind(id.into_inner())
            .bind(&valid)
            .execute(self.db.pool())
            .await?;
        }

        Ok(valid.into_iter().map(AssetId::from_uuid).collect())
    }

    pub async fn remove_assets(
        &self,
        principal: &Principal,
        id: SharedLinkId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AssetId>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared link visitors cannot mutate link assets".into(),
            ));
        }

        let row = sqlx::query("SELECT user_id, type FROM shared_links WHERE id = $1")
            .bind(id.into_inner())
            .fetch_optional(self.db.pool())
            .await?;
        let Some(row) = row else {
            return Err(ApiError::NotFound("shared link not found".into()));
        };
        if row.get::<Uuid, _>("user_id") != principal.user_id.into_inner() {
            return Err(ApiError::Forbidden("not shared link owner".into()));
        }
        if row.get::<String, _>("type") != "INDIVIDUAL" {
            return Err(ApiError::BadRequest(
                "assets can only be removed from INDIVIDUAL shared links".into(),
            ));
        }

        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        let removed: Vec<Uuid> = sqlx::query_scalar(
            "DELETE FROM shared_link_assets
              WHERE shared_link_id = $1 AND asset_id = ANY($2)
             RETURNING asset_id",
        )
        .bind(id.into_inner())
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?;

        Ok(removed.into_iter().map(AssetId::from_uuid).collect())
    }

    async fn validate_individual_assets(
        &self,
        principal: &Principal,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<Uuid>> {
        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }
        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        let allowed = self
            .access
            .allowed_ids(principal, ResourceKind::Asset, Permission::AssetShare, &raw_ids)
            .await?;

        let unlocked: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM assets
              WHERE id = ANY($1) AND status NOT IN ('partial','deleted') AND visibility <> 'locked'",
        )
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?
        .into_iter()
        .collect();

        Ok(raw_ids
            .into_iter()
            .filter(|id| allowed.contains(id) && unlocked.contains(id))
            .collect())
    }

    async fn resolve_link_asset_ids(&self, dto: &SharedLinkResponseDto) -> ApiResult<Vec<AssetId>> {
        let rows: Vec<Uuid> = match dto.link_type {
            SharedLinkType::Album => {
                let Some(aid) = dto.album_id else {
                    return Ok(Vec::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id FROM album_assets aa
                     JOIN assets a ON a.id = aa.asset_id
                     WHERE aa.album_id = $1 AND a.status NOT IN ('partial','deleted') AND a.visibility <> 'locked'",
                )
                .bind(aid.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
            SharedLinkType::Individual => {
                sqlx::query_scalar(
                    "SELECT a.id FROM shared_link_assets sla
                     JOIN assets a ON a.id = sla.asset_id
                     WHERE sla.shared_link_id = $1 AND a.status NOT IN ('partial','deleted') AND a.visibility <> 'locked'",
                )
                .bind(dto.id.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
            SharedLinkType::SmartAlbum => {
                let Some(said) = dto.smart_album_id else {
                    return Ok(Vec::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id FROM smart_album_assets saa
                     JOIN smart_albums sa ON sa.id = saa.smart_album_id AND sa.deleted_at IS NULL AND sa.evaluation_mode = 'materialized'
                     JOIN assets a ON a.id = saa.asset_id
                     WHERE saa.smart_album_id = $1 AND a.status NOT IN ('partial','deleted') AND a.visibility <> 'locked'",
                )
                .bind(said.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
            SharedLinkType::Memory => {
                let Some(mid) = dto.memory_id else {
                    return Ok(Vec::new());
                };
                sqlx::query_scalar(
                    "SELECT a.id FROM memory_assets ma
                     JOIN assets a ON a.id = ma.asset_id
                     WHERE ma.memory_id = $1 AND a.status NOT IN ('partial','deleted') AND a.visibility <> 'locked'",
                )
                .bind(mid.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
        };
        Ok(rows.into_iter().map(AssetId::from_uuid).collect())
    }
}

fn hash_link_password(password: &str) -> ApiResult<String> {
    Argon2::default()
        .hash_password(password.as_bytes())
        .map(|h| h.to_string())
        .map_err(|e| ApiError::Internal(format!("argon2 hash failed: {e}")))
}

fn verify_link_password(password: &str, hash: &str) -> bool {
    let Ok(parsed) = PasswordHash::new(hash) else {
        return false;
    };
    Argon2::default()
        .verify_password(password.as_bytes(), &parsed)
        .is_ok()
}

fn validate_slug(slug: &str) -> ApiResult<()> {
    if slug.is_empty()
        || slug.len() > 64
        || !slug
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err(ApiError::BadRequest(
            "slug must be 1..=64 ASCII alphanumeric, '-' or '_' characters".into(),
        ));
    }
    Ok(())
}

fn shared_link_dto_from_row(row: &sqlx::postgres::PgRow) -> SharedLinkResponseDto {
    let key_bytes: Vec<u8> = row.get("key");
    let type_str: String = row.get("type");
    let link_type = match type_str.as_str() {
        "ALBUM" => SharedLinkType::Album,
        "SMART_ALBUM" => SharedLinkType::SmartAlbum,
        "MEMORY" => SharedLinkType::Memory,
        _ => SharedLinkType::Individual,
    };

    SharedLinkResponseDto {
        id: SharedLinkId::from_uuid(row.get("id")),
        user_id: UserId::from_uuid(row.get("user_id")),
        key: hex::encode(key_bytes),
        slug: row.get("slug"),
        link_type,
        album_id: row.get::<Option<Uuid>, _>("album_id").map(AlbumId::from_uuid),
        smart_album_id: row
            .get::<Option<Uuid>, _>("smart_album_id")
            .map(SmartAlbumId::from_uuid),
        memory_id: row
            .get::<Option<Uuid>, _>("memory_id")
            .map(MemoryId::from_uuid),
        description: row.get("description"),
        expires_at: row.get("expires_at"),
        allow_upload: row.get("allow_upload"),
        allow_download: row.get("allow_download"),
        show_exif: row.get("show_exif"),
        show_people: row.get("show_people"),
        created_at: row.get("created_at"),
    }
}

fn map_shared_link_err(e: sqlx::Error) -> ApiError {
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some("23505")
    {
        return ApiError::Conflict("shared link slug or key already exists".into());
    }
    ApiError::Database(e)
}
