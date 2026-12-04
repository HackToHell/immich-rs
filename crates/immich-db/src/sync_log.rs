use crate::pool::{Db, Tx};
use chrono::{DateTime, Utc};
use immich_core::ApiResult;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncChangelogEntry {
    pub seq: i64,
    pub txid: i64,
    pub update_id: Uuid,
    pub entity_type: String,
    pub entity_id: Uuid,
    pub secondary_id: Option<Uuid>,
    pub extra_key: Option<String>,
    pub op: String,
    pub recipient_user_id: Option<Uuid>,
    pub owner_id: Option<Uuid>,
    pub album_id: Option<Uuid>,
    pub cluster_group_id: Option<Uuid>,
    pub created_at: DateTime<Utc>,
}

/// Write a per-recipient or scoped revocation tombstone inside the same transaction as a grant/membership mutation.
pub async fn record_revocation(
    tx: &mut Tx<'_>,
    entity_type: &str,
    entity_id: Uuid,
    secondary_id: Option<Uuid>,
    recipient_user_id: Option<Uuid>,
    owner_id: Option<Uuid>,
    album_id: Option<Uuid>,
) -> ApiResult<()> {
    sqlx::query(
        "INSERT INTO sync_changelog (entity_type, entity_id, secondary_id, op, recipient_user_id, owner_id, album_id)
         VALUES ($1, $2, $3, 'revoke', $4, $5, $6)",
    )
    .bind(entity_type)
    .bind(entity_id)
    .bind(secondary_id)
    .bind(recipient_user_id)
    .bind(owner_id)
    .bind(album_id)
    .execute(tx.as_conn())
    .await?;
    Ok(())
}

/// Commit-order-safe snapshot horizon (`pg_snapshot_xmin(pg_current_snapshot())`) as i64.
/// Streaming only rows with `txid < xmin` guarantees concurrent slower write transactions are NEVER skipped.
pub async fn current_safe_xid_horizon(db: &Db) -> ApiResult<i64> {
    let xmin: i64 = sqlx::query_scalar(
        "SELECT pg_snapshot_xmin(pg_current_snapshot())::text::bigint",
    )
    .fetch_one(db.pool())
    .await?;
    Ok(xmin)
}

/// Safe upper-bound UUIDv7 watermark for per-table `update_id` scans, capped at the earliest active
/// write transaction in `pg_stat_activity` minus 1ms so uncommitted writes cannot be skipped.
pub async fn safe_entity_update_watermark(db: &Db) -> ApiResult<Uuid> {
    let wm: Uuid = sqlx::query_scalar(
        "SELECT public.immich_uuid_v7(
            COALESCE(
                (SELECT MIN(xact_start) - interval '1 millisecond'
                   FROM pg_stat_activity
                  WHERE datname = current_database()
                    AND backend_xid IS NOT NULL
                    AND pid <> pg_backend_pid()),
                clock_timestamp() - interval '1 millisecond'
            )
        )",
    )
    .fetch_one(db.pool())
    .await?;
    Ok(wm)
}

/// Read commit-safe changelog entries visible to `user_id` after `(after_txid, after_seq)`
/// strictly below the active snapshot `xmin` horizon.
pub async fn read_user_changelog(
    db: &Db,
    user_id: Uuid,
    cluster_group_id: Uuid,
    after_txid: i64,
    after_seq: i64,
    limit: i64,
) -> ApiResult<(i64, Vec<SyncChangelogEntry>)> {
    let xmin = current_safe_xid_horizon(db).await?;
    let rows = sqlx::query(
        "SELECT seq, txid::text::bigint AS txid_num, update_id, entity_type, entity_id,
                secondary_id, extra_key, op, recipient_user_id, owner_id, album_id,
                cluster_group_id, created_at
           FROM sync_changelog
          WHERE txid::text::bigint < $1
            AND (txid::text::bigint > $2 OR (txid::text::bigint = $2 AND seq > $3))
            AND (
                recipient_user_id = $4
                OR owner_id = $4
                OR cluster_group_id = $5
                OR album_id IN (SELECT album_id FROM v_album_users WHERE user_id = $4)
            )
          ORDER BY txid ASC, seq ASC
          LIMIT $6",
    )
    .bind(xmin)
    .bind(after_txid)
    .bind(after_seq)
    .bind(user_id)
    .bind(cluster_group_id)
    .bind(limit.clamp(1, 2000))
    .fetch_all(db.pool())
    .await?;

    let entries = rows
        .into_iter()
        .map(|r| SyncChangelogEntry {
            seq: r.get("seq"),
            txid: r.get("txid_num"),
            update_id: r.get("update_id"),
            entity_type: r.get("entity_type"),
            entity_id: r.get("entity_id"),
            secondary_id: r.get("secondary_id"),
            extra_key: r.get("extra_key"),
            op: r.get("op"),
            recipient_user_id: r.get("recipient_user_id"),
            owner_id: r.get("owner_id"),
            album_id: r.get("album_id"),
            cluster_group_id: r.get("cluster_group_id"),
            created_at: r.get("created_at"),
        })
        .collect();

    Ok((xmin, entries))
}

/// Prune changelog rows older than `retention_days` (default 31 days; sessions >30d receive SyncResetV1).
pub async fn prune_changelog(db: &Db, retention_days: i32) -> ApiResult<u64> {
    let res = sqlx::query(
        "DELETE FROM sync_changelog WHERE created_at < clock_timestamp() - make_interval(days => $1)",
    )
    .bind(retention_days.max(31))
    .execute(db.pool())
    .await?;
    Ok(res.rows_affected())
}
