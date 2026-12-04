use crate::hashing::compute_backend_sha256;
use chrono::{DateTime, Utc};
use immich_config::{render_storage_template, ConfigHandle, TemplateContext};
use immich_core::{
    ApiError, ApiResult, AssetId, StorageBackend, StorageKey, UserId,
};
use immich_db::{advisory_xact_lock, str_lock_key, Db, LockNamespace};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "camelCase")]
pub enum MigrationOutcome {
    Moved {
        asset_id: AssetId,
        old_path: String,
        new_path: String,
    },
    Unchanged {
        asset_id: AssetId,
        path: String,
    },
    Skipped {
        asset_id: AssetId,
        reason: String,
    },
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationBatchStats {
    pub moved: u64,
    pub unchanged: u64,
    pub skipped: u64,
    pub recovered: u64,
}

/// Crash-safe storage template migrator backed by `move_history` (`UNIQUE (new_path)`),
/// `immich_config::render_storage_template`, `StorageBackend::copy`/`delete`, and
/// `LockNamespace::StorageTemplateMigration`.
#[derive(Clone)]
pub struct StorageTemplateMigrator {
    db: Db,
    storage: Arc<dyn StorageBackend>,
    config: ConfigHandle,
}

impl StorageTemplateMigrator {
    pub fn new(db: Db, storage: Arc<dyn StorageBackend>, config: ConfigHandle) -> Self {
        Self {
            db,
            storage,
            config,
        }
    }

    /// Migrate a single asset using the current `SystemConfigDto.storage_template`.
    pub async fn migrate_asset(&self, asset_id: AssetId) -> ApiResult<MigrationOutcome> {
        let cfg = self.config.system().await;
        self.migrate_asset_with_template(
            asset_id,
            &cfg.storage_template.template,
            cfg.storage_template.hash_verification_enabled,
        )
        .await
    }

    /// Migrate a single asset using an explicit template string and hash verification flag.
    pub async fn migrate_asset_with_template(
        &self,
        asset_id: AssetId,
        template: &str,
        verify_hash: bool,
    ) -> ApiResult<MigrationOutcome> {
        let asset_row = sqlx::query(
            "SELECT a.id, a.owner_id, a.type, a.status, a.is_external,
                    a.original_path, a.original_file_name, a.local_date_time,
                    a.checksum_sha256, u.storage_label
               FROM assets a
               JOIN users u ON u.id = a.owner_id
              WHERE a.id = $1",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("asset not found: {asset_id}")))?;

        let status: String = asset_row.get("status");
        let is_external: bool = asset_row.get("is_external");
        if is_external {
            return Ok(MigrationOutcome::Skipped {
                asset_id,
                reason: "external library assets are not moved".into(),
            });
        }
        if status != "active" && status != "trashed" {
            return Ok(MigrationOutcome::Skipped {
                asset_id,
                reason: format!("asset status is {status}"),
            });
        }

        let owner_id = UserId::from_uuid(asset_row.get("owner_id"));
        let asset_type: String = asset_row.get("type");
        let old_path: String = asset_row.get("original_path");
        let original_file_name: String = asset_row.get("original_file_name");
        let local_date_time: DateTime<Utc> = asset_row.get("local_date_time");
        let checksum_sha256: Option<Vec<u8>> = asset_row.get("checksum_sha256");
        let storage_label: Option<String> = asset_row.get("storage_label");

        let album_name: Option<String> = sqlx::query_scalar(
            "SELECT al.album_name
               FROM album_assets aa
               JOIN albums al ON al.id = aa.album_id
              WHERE aa.asset_id = $1
              ORDER BY aa.created_at ASC
              LIMIT 1",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let (stem, ext) = split_filename(&original_file_name);
        let short_type = match asset_type.as_str() {
            "IMAGE" => "IMG",
            "VIDEO" => "VID",
            "AUDIO" => "AUD",
            _ => "OTH",
        };
        let asset_id_str = asset_id.to_string();
        let ctx = TemplateContext {
            date: local_date_time,
            filename: &stem,
            ext: &ext,
            filetype: short_type,
            filetype_full: &asset_type,
            asset_id: &asset_id_str,
            album: album_name.as_deref(),
        };

        let rendered = render_storage_template(template, &ctx)?;
        let owner_dir = storage_label
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(sanitize_owner_label)
            .unwrap_or_else(|| owner_id.to_string());
        let desired_path = format!("library/{owner_dir}/{rendered}");

        // Phase 1: Record move intent in `move_history` under StorageTemplateMigration lock
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::StorageTemplateMigration,
            str_lock_key("storage_template_migration"),
        )
        .await?;

        // Re-read authoritative `original_path` under lock
        let current_path: String = sqlx::query_scalar(
            "SELECT original_path FROM assets WHERE id = $1 FOR UPDATE",
        )
        .bind(asset_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        // Resume any pending move_history row if a previous attempt crashed mid-move
        let pending_new_path: Option<String> = sqlx::query_scalar(
            "SELECT new_path
               FROM move_history
              WHERE entity_id = $1
                AND path_type = 'original'
                AND old_path = $2
              ORDER BY created_at DESC
              LIMIT 1",
        )
        .bind(asset_id.into_inner())
        .bind(&current_path)
        .fetch_optional(tx.as_conn())
        .await?;

        let target_path = if let Some(existing_target) = pending_new_path {
            existing_target
        } else {
            if desired_path == current_path {
                return Ok(MigrationOutcome::Unchanged {
                    asset_id,
                    path: current_path,
                });
            }

            let unique_target =
                resolve_unique_target_path(&mut tx, asset_id, &desired_path).await?;

            sqlx::query(
                "INSERT INTO move_history (entity_id, path_type, old_path, new_path)
                 VALUES ($1, 'original', $2, $3)",
            )
            .bind(asset_id.into_inner())
            .bind(&current_path)
            .bind(&unique_target)
            .execute(tx.as_conn())
            .await?;

            unique_target
        };

        tx.commit().await?;

        self.execute_move_phases(
            asset_id,
            &current_path,
            &target_path,
            if verify_hash {
                checksum_sha256.as_deref()
            } else {
                None
            },
        )
        .await?;

        Ok(MigrationOutcome::Moved {
            asset_id,
            old_path,
            new_path: target_path,
        })
    }

    /// Migrate all non-external active/trashed assets for `owner_id` (or all users if `None`),
    /// recovering any incomplete `move_history` entries first.
    pub async fn migrate_all(
        &self,
        owner_id: Option<UserId>,
        template: Option<&str>,
        verify_hash: bool,
    ) -> ApiResult<MigrationBatchStats> {
        let mut stats = MigrationBatchStats {
            recovered: self.recover_pending_moves(verify_hash).await?,
            ..Default::default()
        };

        let tmpl = match template {
            Some(t) => t.to_string(),
            None => self.config.system().await.storage_template.template,
        };

        let asset_ids: Vec<Uuid> = match owner_id {
            Some(uid) => {
                sqlx::query_scalar(
                    "SELECT id FROM assets
                      WHERE owner_id = $1
                        AND is_external = false
                        AND status IN ('active','trashed')
                      ORDER BY created_at ASC",
                )
                .bind(uid.into_inner())
                .fetch_all(self.db.pool())
                .await?
            }
            None => {
                sqlx::query_scalar(
                    "SELECT id FROM assets
                      WHERE is_external = false
                        AND status IN ('active','trashed')
                      ORDER BY created_at ASC",
                )
                .fetch_all(self.db.pool())
                .await?
            }
        };

        for aid in asset_ids {
            match self
                .migrate_asset_with_template(AssetId::from_uuid(aid), &tmpl, verify_hash)
                .await?
            {
                MigrationOutcome::Moved { .. } => stats.moved += 1,
                MigrationOutcome::Unchanged { .. } => stats.unchanged += 1,
                MigrationOutcome::Skipped { .. } => stats.skipped += 1,
            }
        }

        Ok(stats)
    }

    /// Resume any unfinished moves recorded in `move_history` where `assets.original_path`
    /// still points to `move_history.old_path`.
    pub async fn recover_pending_moves(&self, verify_hash: bool) -> ApiResult<u64> {
        let pending = sqlx::query(
            "SELECT mh.entity_id, mh.old_path, mh.new_path, a.checksum_sha256
               FROM move_history mh
               JOIN assets a ON a.id = mh.entity_id
              WHERE mh.path_type = 'original'
                AND a.original_path = mh.old_path
              ORDER BY mh.created_at ASC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut recovered = 0u64;
        for row in pending {
            let asset_id = AssetId::from_uuid(row.get("entity_id"));
            let old_path: String = row.get("old_path");
            let new_path: String = row.get("new_path");
            let sha256: Option<Vec<u8>> = row.get("checksum_sha256");

            self.execute_move_phases(
                asset_id,
                &old_path,
                &new_path,
                if verify_hash { sha256.as_deref() } else { None },
            )
            .await?;
            recovered += 1;
        }
        Ok(recovered)
    }

    async fn execute_move_phases(
        &self,
        asset_id: AssetId,
        old_path: &str,
        new_path: &str,
        expected_sha256: Option<&[u8]>,
    ) -> ApiResult<()> {
        let old_key = StorageKey::parse(old_path)?;
        let new_key = StorageKey::parse(new_path)?;

        // Phase 2: Copy in storage if source exists (or verify target exists from prior partial run)
        if old_key != new_key {
            if self.storage.head(&old_key).await?.is_some() {
                self.storage.copy(&old_key, &new_key).await?;
                if let Some(expected) = expected_sha256 {
                    let actual = compute_backend_sha256(&*self.storage, &new_key, None).await?;
                    if actual != expected {
                        let _ = self.storage.delete(&new_key).await;
                        return Err(ApiError::Internal(format!(
                            "hash mismatch after copying {} -> {}",
                            old_key.as_str(),
                            new_key.as_str()
                        )));
                    }
                }
            } else if self.storage.head(&new_key).await?.is_none() {
                return Err(ApiError::NotFound(format!(
                    "neither source {} nor target {} exists during template migration",
                    old_key.as_str(),
                    new_key.as_str()
                )));
            }
        }

        // Phase 3: Update DB path atomically under StorageTemplateMigration lock
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::StorageTemplateMigration,
            str_lock_key("storage_template_migration"),
        )
        .await?;

        sqlx::query(
            "UPDATE assets
                SET original_path = $2
              WHERE id = $1
                AND original_path = $3",
        )
        .bind(asset_id.into_inner())
        .bind(new_key.as_str())
        .bind(old_key.as_str())
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;

        // Phase 4: Remove old object after DB commit
        if old_key != new_key {
            let _ = self.storage.delete(&old_key).await;
        }

        Ok(())
    }
}

async fn resolve_unique_target_path(
    tx: &mut immich_db::Tx<'_>,
    asset_id: AssetId,
    desired_path: &str,
) -> ApiResult<String> {
    let mut candidate = desired_path.to_string();
    let (base_no_ext, ext_dot) = match desired_path.rfind('.') {
        Some(idx) if desired_path[idx..].len() <= 16 && !desired_path[idx..].contains('/') => {
            (&desired_path[..idx], &desired_path[idx..])
        }
        _ => (desired_path, ""),
    };

    for attempt in 0..32u32 {
        let asset_conflict: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM assets
                 WHERE original_path = $1
                   AND id <> $2
                   AND status <> 'deleted'
             )",
        )
        .bind(&candidate)
        .bind(asset_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        let history_conflict: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM move_history WHERE new_path = $1)",
        )
        .bind(&candidate)
        .fetch_one(tx.as_conn())
        .await?;

        if !asset_conflict && !history_conflict {
            StorageKey::parse(&candidate)?;
            return Ok(candidate);
        }

        let suffix = if attempt == 0 {
            let id_hex = asset_id.into_inner().simple().to_string();
            format!("+{}", &id_hex[..8])
        } else {
            let id_hex = asset_id.into_inner().simple().to_string();
            format!("+{}-{attempt}", &id_hex[..8])
        };
        candidate = format!("{base_no_ext}{suffix}{ext_dot}");
    }

    Err(ApiError::Conflict(format!(
        "could not find unique storage template path for {desired_path}"
    )))
}

fn split_filename(file_name: &str) -> (String, String) {
    let p = Path::new(file_name);
    let stem = p
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "file".to_string());
    let ext = p
        .extension()
        .map(|e| e.to_string_lossy().into_owned())
        .unwrap_or_default();
    (stem, ext)
}

fn sanitize_owner_label(label: &str) -> String {
    let cleaned: String = label
        .chars()
        .map(|c| match c {
            '/' | '\\' | '\0' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect::<String>()
        .trim_matches('.')
        .to_string();
    if cleaned.is_empty() {
        "user".to_string()
    } else {
        cleaned
    }
}
