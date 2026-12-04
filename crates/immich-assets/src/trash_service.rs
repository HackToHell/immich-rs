use chrono::Duration;
use immich_core::{
    ApiError, ApiResult, AssetId, Clock, DomainEvent, EventBus, Permission, Principal, SystemClock,
    UserId,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::HashMap;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmptyTrashResult {
    pub deleted_count: u64,
    pub freed_bytes: i64,
    pub storage_keys_to_purge: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PurgeTrashResult {
    pub deleted_count: u64,
    pub freed_bytes: i64,
    pub storage_keys_to_purge: Vec<String>,
}

#[derive(Clone)]
pub struct TrashService {
    db: Db,
    events: Arc<dyn EventBus>,
    clock: Arc<dyn Clock>,
}

impl TrashService {
    pub fn new(db: Db, events: Arc<dyn EventBus>, clock: Arc<dyn Clock>) -> Self {
        Self { db, events, clock }
    }

    pub fn with_system_clock(db: Db, events: Arc<dyn EventBus>) -> Self {
        Self::new(db, events, Arc::new(SystemClock))
    }

    pub async fn soft_delete_assets(
        &self,
        principal: &Principal,
        asset_ids: &[AssetId],
    ) -> ApiResult<u64> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete assets".into(),
            ));
        }
        if !principal.has_permission(Permission::AssetDelete) {
            return Err(ApiError::Forbidden(
                "missing asset.delete permission".into(),
            ));
        }
        if asset_ids.is_empty() {
            return Ok(0);
        }

        let now = self.clock.now();
        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|id| id.into_inner()).collect();

        let rows = sqlx::query(
            "SELECT id, visibility FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_all(self.db.pool())
        .await?;

        if rows.len() != raw_ids.len() {
            return Err(ApiError::Forbidden(
                "cannot trash assets not owned by caller".into(),
            ));
        }

        for row in &rows {
            let vis: String = row.get("visibility");
            if vis == "locked" && !principal.is_elevated(now) {
                return Err(ApiError::Forbidden(
                    "trashing locked assets requires an active PIN-unlocked session".into(),
                ));
            }
        }

        let res = sqlx::query(
            "UPDATE assets
                SET status = 'trashed',
                    deleted_at = $3
              WHERE id = ANY($1) AND owner_id = $2 AND status = 'active'",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .bind(now)
        .execute(self.db.pool())
        .await?;

        for &id in asset_ids {
            self.events
                .publish(DomainEvent::AssetChanged {
                    asset_id: id,
                    owner_id: principal.user_id,
                    changed_fields: vec!["isTrashed".to_string()],
                })
                .await?;
        }

        Ok(res.rows_affected())
    }

    pub async fn restore_assets(
        &self,
        principal: &Principal,
        asset_ids: &[AssetId],
    ) -> ApiResult<u64> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot restore assets".into(),
            ));
        }
        if !principal.has_permission(Permission::AssetDelete) {
            return Err(ApiError::Forbidden(
                "missing asset.delete permission".into(),
            ));
        }
        if asset_ids.is_empty() {
            return Ok(0);
        }

        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = asset_ids.iter().map(|id| id.into_inner()).collect();

        let owned_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_one(self.db.pool())
        .await?;

        if owned_count as usize != raw_ids.len() {
            return Err(ApiError::Forbidden(
                "cannot restore assets not owned by caller".into(),
            ));
        }

        let res = sqlx::query(
            "UPDATE assets
                SET status = 'active',
                    deleted_at = NULL
              WHERE id = ANY($1) AND owner_id = $2 AND status = 'trashed'",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .execute(self.db.pool())
        .await?;

        for &id in asset_ids {
            self.events
                .publish(DomainEvent::AssetChanged {
                    asset_id: id,
                    owner_id: principal.user_id,
                    changed_fields: vec!["isTrashed".to_string()],
                })
                .await?;
        }

        Ok(res.rows_affected())
    }

    pub async fn restore_all_trash(&self, principal: &Principal) -> ApiResult<u64> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot restore trash".into(),
            ));
        }
        if !principal.has_permission(Permission::AssetDelete) {
            return Err(ApiError::Forbidden(
                "missing asset.delete permission".into(),
            ));
        }

        let owner_id = principal.user_id.into_inner();
        let restored_ids: Vec<Uuid> = sqlx::query_scalar(
            "UPDATE assets
                SET status = 'active',
                    deleted_at = NULL
              WHERE owner_id = $1 AND status = 'trashed'
             RETURNING id",
        )
        .bind(owner_id)
        .fetch_all(self.db.pool())
        .await?;

        let count = restored_ids.len() as u64;
        for id in restored_ids {
            self.events
                .publish(DomainEvent::AssetChanged {
                    asset_id: AssetId::from_uuid(id),
                    owner_id: principal.user_id,
                    changed_fields: vec!["isTrashed".to_string()],
                })
                .await?;
        }

        Ok(count)
    }

    pub async fn empty_trash(&self, principal: &Principal) -> ApiResult<EmptyTrashResult> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot empty trash".into(),
            ));
        }
        if !principal.has_permission(Permission::AssetDelete) {
            return Err(ApiError::Forbidden(
                "missing asset.delete permission".into(),
            ));
        }

        let owner_id = principal.user_id.into_inner();
        let mut tx = self.db.begin().await?;

        // Lock user row to keep quota_usage_in_bytes consistent
        sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
            .bind(owner_id)
            .fetch_optional(tx.as_conn())
            .await?;

        let rows = sqlx::query(
            "SELECT id, original_path, file_size_in_bytes, is_external
               FROM assets
              WHERE owner_id = $1 AND status = 'trashed'
              FOR UPDATE",
        )
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.is_empty() {
            return Ok(EmptyTrashResult {
                deleted_count: 0,
                freed_bytes: 0,
                storage_keys_to_purge: Vec::new(),
            });
        }

        let mut asset_ids = Vec::with_capacity(rows.len());
        let mut storage_keys = Vec::new();
        let mut freed_bytes: i64 = 0;

        for row in &rows {
            let id: Uuid = row.get("id");
            let orig_path: String = row.get("original_path");
            let size: i64 = row.get("file_size_in_bytes");
            let is_external: bool = row.get("is_external");

            asset_ids.push(id);
            freed_bytes = freed_bytes.saturating_add(size);
            if !is_external && !orig_path.is_empty() {
                storage_keys.push(orig_path);
            }
        }

        let derived_paths: Vec<String> = sqlx::query_scalar(
            "SELECT path FROM asset_files WHERE asset_id = ANY($1)",
        )
        .bind(&asset_ids)
        .fetch_all(tx.as_conn())
        .await?;
        storage_keys.extend(derived_paths);

        // Clean up any stacks whose primary_asset_id is being permanently deleted
        sqlx::query("DELETE FROM stacks WHERE primary_asset_id = ANY($1)")
            .bind(&asset_ids)
            .execute(tx.as_conn())
            .await?;

        let del_res = sqlx::query("DELETE FROM assets WHERE id = ANY($1) AND owner_id = $2")
            .bind(&asset_ids)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;

        sqlx::query(
            "UPDATE users
                SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
              WHERE id = $1",
        )
        .bind(owner_id)
        .bind(freed_bytes)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        let typed_ids: Vec<AssetId> = asset_ids.into_iter().map(AssetId::from_uuid).collect();
        self.events
            .publish(DomainEvent::AssetDeleted {
                asset_ids: typed_ids,
                owner_id: principal.user_id,
            })
            .await?;

        Ok(EmptyTrashResult {
            deleted_count: del_res.rows_affected(),
            freed_bytes,
            storage_keys_to_purge: storage_keys,
        })
    }

    pub async fn purge_expired_trash(&self, days: u32) -> ApiResult<PurgeTrashResult> {
        let cutoff = self.clock.now() - Duration::days(days as i64);
        let mut tx = self.db.begin_long().await?;

        let rows = sqlx::query(
            "SELECT id, owner_id, original_path, file_size_in_bytes, is_external
               FROM assets
              WHERE status = 'trashed' AND deleted_at IS NOT NULL AND deleted_at <= $1
              FOR UPDATE",
        )
        .bind(cutoff)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.is_empty() {
            return Ok(PurgeTrashResult {
                deleted_count: 0,
                freed_bytes: 0,
                storage_keys_to_purge: Vec::new(),
            });
        }

        let mut all_ids = Vec::with_capacity(rows.len());
        let mut storage_keys = Vec::new();
        let mut total_freed: i64 = 0;
        let mut by_owner: HashMap<Uuid, (Vec<AssetId>, i64)> = HashMap::new();

        for row in &rows {
            let id: Uuid = row.get("id");
            let owner_id: Uuid = row.get("owner_id");
            let orig_path: String = row.get("original_path");
            let size: i64 = row.get("file_size_in_bytes");
            let is_external: bool = row.get("is_external");

            all_ids.push(id);
            total_freed = total_freed.saturating_add(size);
            if !is_external && !orig_path.is_empty() {
                storage_keys.push(orig_path);
            }
            let entry = by_owner.entry(owner_id).or_insert_with(|| (Vec::new(), 0));
            entry.0.push(AssetId::from_uuid(id));
            entry.1 = entry.1.saturating_add(size);
        }

        let derived_paths: Vec<String> = sqlx::query_scalar(
            "SELECT path FROM asset_files WHERE asset_id = ANY($1)",
        )
        .bind(&all_ids)
        .fetch_all(tx.as_conn())
        .await?;
        storage_keys.extend(derived_paths);

        sqlx::query("DELETE FROM stacks WHERE primary_asset_id = ANY($1)")
            .bind(&all_ids)
            .execute(tx.as_conn())
            .await?;

        let del_res = sqlx::query("DELETE FROM assets WHERE id = ANY($1)")
            .bind(&all_ids)
            .execute(tx.as_conn())
            .await?;

        for (&owner_id, (_, freed)) in &by_owner {
            sqlx::query(
                "UPDATE users
                    SET quota_usage_in_bytes = GREATEST(0, quota_usage_in_bytes - $2)
                  WHERE id = $1",
            )
            .bind(owner_id)
            .bind(*freed)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;

        for (owner_id, (asset_ids, _)) in by_owner {
            self.events
                .publish(DomainEvent::AssetDeleted {
                    asset_ids,
                    owner_id: UserId::from_uuid(owner_id),
                })
                .await?;
        }

        Ok(PurgeTrashResult {
            deleted_count: del_res.rows_affected(),
            freed_bytes: total_freed,
            storage_keys_to_purge: storage_keys,
        })
    }
}
