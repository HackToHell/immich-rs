use crate::pool::Db;
use crate::sync_log::record_revocation;
use chrono::{DateTime, Utc};
use immich_core::{ApiError, ApiResult, AssetId, AssetVisibility, Principal};
use uuid::Uuid;

/// Atomic locked-vault transition routine.
///
/// Locking an asset MUST atomically:
/// 1. Verify caller owns every target asset AND holds an active PIN-unlocked session.
/// 2. Remove the asset from ALL derived/shared relations:
///    - `album_assets` (recording `AlbumToAssetDeleteV1` tombstones)
///    - `smart_album_assets`
///    - `memory_assets`
///    - `shared_link_assets`
///    - direct `resource_grants` (`asset_id`)
/// 3. Clear album/smart-album thumbnail pointers pointing to the asset.
/// 4. Clear `person_profiles.face_asset_id` & `thumbnail_path` for any non-owner profile pointing to a face on this asset.
/// 5. Detach from any stack (dissolving stacks whose primary was this asset).
/// 6. Set `assets.visibility = 'locked'` (which fires `trg_assets_sync_face_state` to update `asset_faces.asset_visibility = 'locked'`).
pub async fn lock_assets(
    db: &Db,
    principal: &Principal,
    asset_ids: &[AssetId],
    now: DateTime<Utc>,
) -> ApiResult<u64> {
    if asset_ids.is_empty() {
        return Ok(0);
    }
    if !principal.is_elevated(now) {
        return Err(ApiError::Forbidden(
            "locking assets requires an active PIN-unlocked session".into(),
        ));
    }

    let owner_id = principal.user_id.into_inner();
    let raw_ids: Vec<Uuid> = asset_ids.iter().map(|id| id.into_inner()).collect();

    let mut tx = db.begin().await?;

    // Verify ownership of EVERY requested asset
    let owned_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM assets WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'",
    )
    .bind(&raw_ids)
    .bind(owner_id)
    .fetch_one(tx.as_conn())
    .await?;

    if owned_count as usize != raw_ids.len() {
        return Err(ApiError::Forbidden("cannot lock assets not owned by caller".into()));
    }

    // 1) Remove from albums & emit sync tombstones for shared album members
    let removed_album_pairs: Vec<(Uuid, Uuid)> = sqlx::query_as(
        "DELETE FROM album_assets WHERE asset_id = ANY($1) RETURNING album_id, asset_id",
    )
    .bind(&raw_ids)
    .fetch_all(tx.as_conn())
    .await?;

    for (album_id, asset_id) in removed_album_pairs {
        record_revocation(
            &mut tx,
            "AlbumToAssetDeleteV1",
            album_id,
            Some(asset_id),
            None,
            Some(owner_id),
            Some(album_id),
        )
        .await?;
    }

    // 2) Strip from smart albums, memories, shared links, and direct asset grants
    sqlx::query("DELETE FROM smart_album_assets WHERE asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    sqlx::query("DELETE FROM memory_assets WHERE asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    sqlx::query("DELETE FROM shared_link_assets WHERE asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    sqlx::query("DELETE FROM resource_grants WHERE asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    // 3) Clear album & smart-album cover thumbnails pointing to locked assets
    sqlx::query("UPDATE albums SET album_thumbnail_asset_id = NULL WHERE album_thumbnail_asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    sqlx::query("UPDATE smart_albums SET album_thumbnail_asset_id = NULL WHERE album_thumbnail_asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    // 4) Clear non-owner person feature faces & thumbnails sourced from locked assets
    sqlx::query(
        "UPDATE person_profiles pp
            SET face_asset_id = NULL,
                thumbnail_path = ''
          WHERE pp.owner_id <> $2
            AND pp.face_asset_id IN (
                SELECT id FROM asset_faces WHERE asset_id = ANY($1)
            )",
    )
    .bind(&raw_ids)
    .bind(owner_id)
    .execute(tx.as_conn())
    .await?;

    // 5) Detach from stacks cleanly (dissolve stacks whose primary asset is being locked)
    sqlx::query("DELETE FROM stacks WHERE primary_asset_id = ANY($1)")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    sqlx::query("UPDATE assets SET stack_id = NULL WHERE id = ANY($1) AND stack_id IS NOT NULL")
        .bind(&raw_ids)
        .execute(tx.as_conn())
        .await?;

    // 6) Mark visibility = 'locked' (triggers asset_faces.asset_visibility = 'locked' atomically)
    let res = sqlx::query(
        "UPDATE assets
            SET visibility = 'locked'
          WHERE id = ANY($1) AND owner_id = $2",
    )
    .bind(&raw_ids)
    .bind(owner_id)
    .execute(tx.as_conn())
    .await?;

    // Emit owner-scoped AssetDeleteV1 tombstone so owner's other non-PIN devices immediately remove locked assets
    for &aid in &raw_ids {
        record_revocation(
            &mut tx,
            "AssetDeleteV1",
            aid,
            None,
            Some(owner_id),
            Some(owner_id),
            None,
        )
        .await?;
    }

    // Emit partner asset delete tombstone so partners immediately drop cached copies
    let partner_recipients: Vec<Uuid> = sqlx::query_scalar(
        "SELECT shared_with_id FROM v_partners WHERE shared_by_id = $1",
    )
    .bind(owner_id)
    .fetch_all(tx.as_conn())
    .await?;

    for recipient in partner_recipients {
        for &aid in &raw_ids {
            record_revocation(
                &mut tx,
                "PartnerAssetDeleteV1",
                aid,
                None,
                Some(recipient),
                Some(owner_id),
                None,
            )
            .await?;
        }
    }

    tx.commit().await?;
    Ok(res.rows_affected())
}

/// Move locked assets back to `timeline` or `archive` (requires PIN-elevated owner session).
pub async fn unlock_assets(
    db: &Db,
    principal: &Principal,
    asset_ids: &[AssetId],
    target_visibility: AssetVisibility,
    now: DateTime<Utc>,
) -> ApiResult<u64> {
    if asset_ids.is_empty() {
        return Ok(0);
    }
    if target_visibility == AssetVisibility::Locked {
        return Err(ApiError::BadRequest("target visibility cannot be locked".into()));
    }
    if !principal.is_elevated(now) {
        return Err(ApiError::Forbidden(
            "unlocking assets requires an active PIN-unlocked session".into(),
        ));
    }
    let owner_id = principal.user_id.into_inner();
    let raw_ids: Vec<Uuid> = asset_ids.iter().map(|id| id.into_inner()).collect();
    let mut tx = db.begin().await?;
    let res = sqlx::query(
        "UPDATE assets
            SET visibility = $3
          WHERE id = ANY($1) AND owner_id = $2 AND visibility = 'locked'",
    )
    .bind(&raw_ids)
    .bind(owner_id)
    .bind(target_visibility.as_str())
    .execute(tx.as_conn())
    .await?;
    tx.commit().await?;
    Ok(res.rows_affected())
}
