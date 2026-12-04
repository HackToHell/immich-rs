use crate::access::UnifiedAccessEvaluator;
use immich_core::{
    AccessEvaluator, ApiError, ApiResult, AssetId, Clock, Permission, Principal, ResourceKind,
    TagId, TagResponseDto,
};
use immich_db::{Db, Tx};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateTagRequest {
    pub name: String,
    pub color: Option<String>,
    pub parent_id: Option<TagId>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateTagRequest {
    pub name: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub color: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub parent_id: Option<Option<TagId>>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct TagService {
    db: Db,
    access: UnifiedAccessEvaluator,
}

impl TagService {
    pub fn new(db: Db) -> Self {
        Self {
            access: UnifiedAccessEvaluator::new(db.clone()),
            db,
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self {
            access: UnifiedAccessEvaluator::with_clock(db.clone(), clock),
            db,
        }
    }

    pub async fn create_tag(
        &self,
        principal: &Principal,
        req: CreateTagRequest,
    ) -> ApiResult<TagResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create tags".into(),
            ));
        }
        let mut tx = self.db.begin().await?;
        let uid = principal.user_id.into_inner();

        let full_value = if let Some(pid) = req.parent_id {
            let leaf = req.name.trim();
            if leaf.is_empty() || leaf.contains('/') {
                return Err(ApiError::BadRequest(
                    "child tag name must be non-empty without '/' when parentId is set".into(),
                ));
            }
            let parent_val: Option<String> = sqlx::query_scalar(
                "SELECT value FROM tags WHERE id = $1 AND user_id = $2",
            )
            .bind(pid.into_inner())
            .bind(uid)
            .fetch_optional(tx.as_conn())
            .await?;
            let Some(pv) = parent_val else {
                return Err(ApiError::NotFound("parent tag not found".into()));
            };
            format!("{pv}/{leaf}")
        } else {
            normalize_tag_path(&req.name)?
        };

        let dto = upsert_tag_path(&mut tx, uid, &full_value, req.color.as_deref()).await?;
        tx.commit().await?;
        Ok(dto)
    }

    pub async fn bulk_upsert(
        &self,
        principal: &Principal,
        values: &[String],
    ) -> ApiResult<Vec<TagResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot upsert tags".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let uid = principal.user_id.into_inner();
        let mut out = Vec::with_capacity(values.len());
        for raw in values {
            let path = normalize_tag_path(raw)?;
            let dto = upsert_tag_path(&mut tx, uid, &path, None).await?;
            out.push(dto);
        }
        tx.commit().await?;
        Ok(out)
    }

    pub async fn list_tags(&self, principal: &Principal) -> ApiResult<Vec<TagResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot list tags".into()));
        }

        let rows = sqlx::query(
            "SELECT id, value, color, parent_id, created_at, updated_at
               FROM tags
              WHERE user_id = $1
              ORDER BY value ASC",
        )
        .bind(principal.user_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(tag_dto_from_row).collect())
    }

    pub async fn get_tag(
        &self,
        principal: &Principal,
        tag_id: TagId,
    ) -> ApiResult<TagResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot read tags".into()));
        }

        let row = sqlx::query(
            "SELECT id, value, color, parent_id, created_at, updated_at
               FROM tags
              WHERE id = $1 AND user_id = $2",
        )
        .bind(tag_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("tag not found".into()));
        };
        Ok(tag_dto_from_row(&row))
    }

    /// Rename, recolor, or move a tag subtree while maintaining `tag_closure` and descendant `value` paths.
    pub async fn update_tag(
        &self,
        principal: &Principal,
        tag_id: TagId,
        req: UpdateTagRequest,
    ) -> ApiResult<TagResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update tags".into(),
            ));
        }

        let mut tx = self.db.begin().await?;
        let uid = principal.user_id.into_inner();
        let tid = tag_id.into_inner();

        let existing = sqlx::query(
            "SELECT id, value, color, parent_id
               FROM tags
              WHERE id = $1 AND user_id = $2
              FOR UPDATE",
        )
        .bind(tid)
        .bind(uid)
        .fetch_optional(tx.as_conn())
        .await?;

        let Some(row) = existing else {
            return Err(ApiError::NotFound("tag not found".into()));
        };

        let old_value: String = row.get("value");
        let old_parent: Option<Uuid> = row.get("parent_id");
        let mut new_color: Option<String> = row.get("color");
        if let Some(c) = req.color {
            new_color = c;
        }

        // Determine target parent_id and target value
        let (target_parent, new_value) = match (req.parent_id, req.name) {
            (Some(opt_parent), maybe_name) => {
                let p_uuid = opt_parent.map(|p| p.into_inner());
                let leaf = match maybe_name {
                    Some(n) => {
                        let t = n.trim();
                        if t.is_empty() || t.contains('/') {
                            return Err(ApiError::BadRequest(
                                "tag leaf name must be non-empty without '/'".into(),
                            ));
                        }
                        t.to_string()
                    }
                    None => old_value.rsplit('/').next().unwrap_or(&old_value).to_string(),
                };
                if let Some(pid) = p_uuid {
                    if pid == tid {
                        return Err(ApiError::BadRequest("tag cannot be its own parent".into()));
                    }
                    let is_cycle: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM tag_closure WHERE ancestor_id = $1 AND descendant_id = $2)",
                    )
                    .bind(tid)
                    .bind(pid)
                    .fetch_one(tx.as_conn())
                    .await?;
                    if is_cycle {
                        return Err(ApiError::BadRequest(
                            "cannot move tag under its own descendant".into(),
                        ));
                    }
                    let p_val: Option<String> = sqlx::query_scalar(
                        "SELECT value FROM tags WHERE id = $1 AND user_id = $2",
                    )
                    .bind(pid)
                    .bind(uid)
                    .fetch_optional(tx.as_conn())
                    .await?;
                    let Some(p_val) = p_val else {
                        return Err(ApiError::NotFound("target parent tag not found".into()));
                    };
                    (Some(pid), format!("{p_val}/{leaf}"))
                } else {
                    (None, leaf)
                }
            }
            (None, Some(new_name)) => {
                let norm = normalize_tag_path(&new_name)?;
                if norm.contains('/') {
                    // Path contains hierarchy: ensure parent hierarchy exists
                    let (parent_path, _) = norm.rsplit_once('/').expect("checked '/'");
                    let parent_dto = upsert_tag_path(&mut tx, uid, parent_path, None).await?;
                    let pid = parent_dto.id.into_inner();
                    let is_cycle: bool = sqlx::query_scalar(
                        "SELECT EXISTS(SELECT 1 FROM tag_closure WHERE ancestor_id = $1 AND descendant_id = $2)",
                    )
                    .bind(tid)
                    .bind(pid)
                    .fetch_one(tx.as_conn())
                    .await?;
                    if is_cycle {
                        return Err(ApiError::BadRequest(
                            "cannot move tag under its own descendant".into(),
                        ));
                    }
                    (Some(pid), norm)
                } else if let Some(pid) = old_parent {
                    let p_val: String =
                        sqlx::query_scalar("SELECT value FROM tags WHERE id = $1")
                            .bind(pid)
                            .fetch_one(tx.as_conn())
                            .await?;
                    (Some(pid), format!("{p_val}/{norm}"))
                } else {
                    (None, norm)
                }
            }
            (None, None) => (old_parent, old_value.clone()),
        };

        if target_parent != old_parent {
            // Detach subtree from external ancestors in tag_closure
            sqlx::query(
                "DELETE FROM tag_closure
                  WHERE descendant_id IN (SELECT descendant_id FROM tag_closure WHERE ancestor_id = $1)
                    AND ancestor_id NOT IN (SELECT descendant_id FROM tag_closure WHERE ancestor_id = $1)",
            )
            .bind(tid)
            .execute(tx.as_conn())
            .await?;

            sqlx::query("UPDATE tags SET parent_id = $2 WHERE id = $1")
                .bind(tid)
                .bind(target_parent)
                .execute(tx.as_conn())
                .await?;

            if let Some(pid) = target_parent {
                sqlx::query(
                    "INSERT INTO tag_closure (ancestor_id, descendant_id, depth)
                     SELECT supertree.ancestor_id, subtree.descendant_id, supertree.depth + subtree.depth + 1
                       FROM tag_closure supertree
                       CROSS JOIN tag_closure subtree
                      WHERE supertree.descendant_id = $1
                        AND subtree.ancestor_id = $2
                     ON CONFLICT (ancestor_id, descendant_id) DO NOTHING",
                )
                .bind(pid)
                .bind(tid)
                .execute(tx.as_conn())
                .await?;
            }
        }

        // Update color and value on tag + prefix on all descendants
        sqlx::query("UPDATE tags SET color = $2 WHERE id = $1")
            .bind(tid)
            .bind(&new_color)
            .execute(tx.as_conn())
            .await?;

        if new_value != old_value {
            let old_prefix = format!("{old_value}/");
            let new_prefix = format!("{new_value}/");

            sqlx::query("UPDATE tags SET value = $2 WHERE id = $1")
                .bind(tid)
                .bind(&new_value)
                .execute(tx.as_conn())
                .await
                .map_err(map_tag_conflict)?;

            // Update descendant values preserving suffix
            sqlx::query(
                "UPDATE tags t
                    SET value = $3 || substring(t.value from char_length($2) + 1)
                   FROM tag_closure tc
                  WHERE tc.ancestor_id = $1
                    AND tc.descendant_id = t.id
                    AND tc.depth > 0
                    AND t.value LIKE $2 || '%'",
            )
            .bind(tid)
            .bind(&old_prefix)
            .bind(&new_prefix)
            .execute(tx.as_conn())
            .await
            .map_err(map_tag_conflict)?;
        }

        let updated = sqlx::query(
            "SELECT id, value, color, parent_id, created_at, updated_at
               FROM tags WHERE id = $1",
        )
        .bind(tid)
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(tag_dto_from_row(&updated))
    }

    pub async fn delete_tag(&self, principal: &Principal, tag_id: TagId) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete tags".into(),
            ));
        }

        let res = sqlx::query("DELETE FROM tags WHERE id = $1 AND user_id = $2")
            .bind(tag_id.into_inner())
            .bind(principal.user_id.into_inner())
            .execute(self.db.pool())
            .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("tag not found".into()));
        }
        Ok(())
    }

    pub async fn tag_assets(
        &self,
        principal: &Principal,
        tag_id: TagId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AssetId>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot tag assets".into()));
        }

        let owns_tag: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM tags WHERE id = $1 AND user_id = $2)",
        )
        .bind(tag_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;
        if !owns_tag {
            return Err(ApiError::NotFound("tag not found".into()));
        }

        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }

        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        let allowed = self
            .access
            .allowed_ids(principal, ResourceKind::Asset, Permission::TagAsset, &raw_ids)
            .await?;

        let active_ids: HashSet<Uuid> = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM assets WHERE id = ANY($1) AND status NOT IN ('partial','deleted')",
        )
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?
        .into_iter()
        .collect();

        let valid: Vec<Uuid> = raw_ids
            .into_iter()
            .filter(|id| allowed.contains(id) && active_ids.contains(id))
            .collect();

        if !valid.is_empty() {
            sqlx::query(
                "INSERT INTO tag_assets (tag_id, asset_id)
                 SELECT $1, aid FROM UNNEST($2::uuid[]) AS aid
                 ON CONFLICT DO NOTHING",
            )
            .bind(tag_id.into_inner())
            .bind(&valid)
            .execute(self.db.pool())
            .await?;
        }

        Ok(valid.into_iter().map(AssetId::from_uuid).collect())
    }

    pub async fn untag_assets(
        &self,
        principal: &Principal,
        tag_id: TagId,
        asset_ids: &[AssetId],
    ) -> ApiResult<Vec<AssetId>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot untag assets".into(),
            ));
        }

        let owns_tag: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM tags WHERE id = $1 AND user_id = $2)",
        )
        .bind(tag_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_one(self.db.pool())
        .await?;
        if !owns_tag {
            return Err(ApiError::NotFound("tag not found".into()));
        }

        if asset_ids.is_empty() {
            return Ok(Vec::new());
        }

        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|a| a.into_inner()).collect();
        let removed: Vec<Uuid> = sqlx::query_scalar(
            "DELETE FROM tag_assets WHERE tag_id = $1 AND asset_id = ANY($2) RETURNING asset_id",
        )
        .bind(tag_id.into_inner())
        .bind(&raw_ids)
        .fetch_all(self.db.pool())
        .await?;

        Ok(removed.into_iter().map(AssetId::from_uuid).collect())
    }

    pub async fn get_descendant_tag_ids(
        &self,
        principal: &Principal,
        tag_id: TagId,
    ) -> ApiResult<Vec<TagId>> {
        let rows: Vec<Uuid> = sqlx::query_scalar(
            "SELECT tc.descendant_id
               FROM tag_closure tc
               JOIN tags t ON t.id = tc.ancestor_id
              WHERE tc.ancestor_id = $1 AND t.user_id = $2
              ORDER BY tc.depth ASC",
        )
        .bind(tag_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.into_iter().map(TagId::from_uuid).collect())
    }
}

async fn upsert_tag_path(
    tx: &mut Tx<'_>,
    user_id: Uuid,
    normalized_path: &str,
    leaf_color: Option<&str>,
) -> ApiResult<TagResponseDto> {
    let parts: Vec<&str> = normalized_path.split('/').collect();
    let mut parent_id: Option<Uuid> = None;
    let mut prefix = String::new();
    let mut last_row = None;

    for (idx, part) in parts.iter().enumerate() {
        if idx > 0 {
            prefix.push('/');
        }
        prefix.push_str(part);
        let is_leaf = idx + 1 == parts.len();
        let color = if is_leaf { leaf_color } else { None };

        let existing = sqlx::query(
            "SELECT id, value, color, parent_id, created_at, updated_at
               FROM tags
              WHERE user_id = $1 AND value = $2",
        )
        .bind(user_id)
        .bind(&prefix)
        .fetch_optional(tx.as_conn())
        .await?;

        let row = if let Some(r) = existing {
            if is_leaf && color.is_some() {
                sqlx::query(
                    "UPDATE tags SET color = $2 WHERE id = $1
                     RETURNING id, value, color, parent_id, created_at, updated_at",
                )
                .bind(r.get::<Uuid, _>("id"))
                .bind(color)
                .fetch_one(tx.as_conn())
                .await?
            } else {
                r
            }
        } else {
            let new_id = Uuid::now_v7();
            let inserted = sqlx::query(
                "INSERT INTO tags (id, user_id, value, color, parent_id)
                 VALUES ($1, $2, $3, $4, $5)
                 RETURNING id, value, color, parent_id, created_at, updated_at",
            )
            .bind(new_id)
            .bind(user_id)
            .bind(&prefix)
            .bind(color)
            .bind(parent_id)
            .fetch_one(tx.as_conn())
            .await?;

            // Insert self closure + inherit parent's ancestors
            sqlx::query(
                "INSERT INTO tag_closure (ancestor_id, descendant_id, depth) VALUES ($1, $1, 0)
                 ON CONFLICT DO NOTHING",
            )
            .bind(new_id)
            .execute(tx.as_conn())
            .await?;

            if let Some(pid) = parent_id {
                sqlx::query(
                    "INSERT INTO tag_closure (ancestor_id, descendant_id, depth)
                     SELECT ancestor_id, $1, depth + 1
                       FROM tag_closure
                      WHERE descendant_id = $2
                     ON CONFLICT DO NOTHING",
                )
                .bind(new_id)
                .bind(pid)
                .execute(tx.as_conn())
                .await?;
            }

            inserted
        };

        parent_id = Some(row.get("id"));
        last_row = Some(row);
    }

    let row = last_row.ok_or_else(|| ApiError::BadRequest("empty tag path".into()))?;
    Ok(tag_dto_from_row(&row))
}

fn normalize_tag_path(raw: &str) -> ApiResult<String> {
    let trimmed = raw.trim().trim_matches('/');
    if trimmed.is_empty() {
        return Err(ApiError::BadRequest("tag name cannot be empty".into()));
    }
    let segments: Vec<&str> = trimmed.split('/').map(str::trim).collect();
    if segments.iter().any(|s| s.is_empty()) {
        return Err(ApiError::BadRequest(
            "tag path cannot contain empty segments".into(),
        ));
    }
    Ok(segments.join("/"))
}

fn tag_dto_from_row(row: &sqlx::postgres::PgRow) -> TagResponseDto {
    let value: String = row.get("value");
    let name = value.rsplit('/').next().unwrap_or(&value).to_string();
    TagResponseDto {
        id: TagId::from_uuid(row.get("id")),
        name,
        value,
        color: row.get("color"),
        parent_id: row.get::<Option<Uuid>, _>("parent_id").map(TagId::from_uuid),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}

fn map_tag_conflict(e: sqlx::Error) -> ApiError {
    if let sqlx::Error::Database(ref db_err) = e
        && db_err.code().as_deref() == Some("23505")
    {
        return ApiError::Conflict("a tag with that path already exists".into());
    }
    ApiError::Database(e)
}
