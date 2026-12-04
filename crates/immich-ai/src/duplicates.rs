use chrono::{DateTime, Utc};
use immich_core::{ApiError, ApiResult, AssetId, EmbeddingSpaceId, UserId};
use immich_db::{advisory_xact_lock, uuid_lock_key, Db, LockNamespace};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DuplicateDetectionOptions {
    pub space_id: Option<EmbeddingSpaceId>,
    pub max_clip_distance: Option<f32>,
    pub max_phash_distance: Option<u32>,
}

impl Default for DuplicateDetectionOptions {
    fn default() -> Self {
        Self {
            space_id: None,
            max_clip_distance: Some(0.01),
            max_phash_distance: Some(6),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DuplicateResolutionAction {
    Trash,
    Delete,
    KeepAll,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DuplicateAssetSummary {
    pub asset_id: AssetId,
    pub original_file_name: String,
    pub file_size_in_bytes: i64,
    pub width: Option<i32>,
    pub height: Option<i32>,
    pub local_date_time: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DuplicateGroupDto {
    pub duplicate_id: Uuid,
    pub assets: Vec<DuplicateAssetSummary>,
}

#[derive(Clone)]
pub struct DuplicateDetectionService {
    db: Db,
}

impl DuplicateDetectionService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    /// Detect near-duplicate clusters for `owner_id` using CLIP cosine distance
    /// and/or pHash Hamming distance, assigning shared `assets.duplicate_id`.
    pub async fn detect_duplicates(
        &self,
        owner_id: UserId,
        options: DuplicateDetectionOptions,
    ) -> ApiResult<Vec<DuplicateGroupDto>> {
        if options.max_clip_distance.is_none() && options.max_phash_distance.is_none() {
            return Err(ApiError::BadRequest(
                "at least one of max_clip_distance or max_phash_distance must be set".into(),
            ));
        }
        if let Some(d) = options.max_clip_distance
            && (!(0.0..=2.0).contains(&d) || !d.is_finite())
        {
            return Err(ApiError::BadRequest(format!(
                "max_clip_distance must be in [0.0, 2.0], got {d}"
            )));
        }
        if let Some(hd) = options.max_phash_distance
            && hd > 64
        {
            return Err(ApiError::BadRequest(format!(
                "max_phash_distance must be <= 64, got {hd}"
            )));
        }

        let owner_uuid = owner_id.into_inner();
        let mut tx = self.db.begin_long().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::DuplicateDetection,
            uuid_lock_key(owner_uuid),
        )
        .await?;

        // Load previously dismissed pairs for this owner
        let dismissed_rows = sqlx::query(
            "SELECT am.asset_id, am.value
               FROM asset_metadata am
               JOIN assets a ON a.id = am.asset_id
              WHERE a.owner_id = $1 AND am.key = 'duplicate_dismissed'",
        )
        .bind(owner_uuid)
        .fetch_all(tx.as_conn())
        .await?;

        let mut dismissed_pairs: HashSet<(Uuid, Uuid)> = HashSet::new();
        for r in dismissed_rows {
            let aid: Uuid = r.get("asset_id");
            let val: serde_json::Value = r.get("value");
            if let Ok(peers) = serde_json::from_value::<Vec<Uuid>>(val) {
                for peer in peers {
                    if aid != peer {
                        let pair = if aid < peer { (aid, peer) } else { (peer, aid) };
                        dismissed_pairs.insert(pair);
                    }
                }
            }
        }

        let mut candidate_edges: HashSet<(Uuid, Uuid)> = HashSet::new();

        // 1) CLIP halfvec cosine distance <= max_clip_distance
        if let Some(max_clip_dist) = options.max_clip_distance {
            let space_row: Option<(Uuid, i32)> = if let Some(sid) = options.space_id {
                sqlx::query_as("SELECT id, dimensions FROM embedding_spaces WHERE id = $1")
                    .bind(sid.into_inner())
                    .fetch_optional(tx.as_conn())
                    .await?
            } else {
                sqlx::query_as(
                    "SELECT id, dimensions FROM embedding_spaces WHERE task = 'clip' AND is_active = true",
                )
                .fetch_optional(tx.as_conn())
                .await?
            };

            if let Some((space_uuid, dims)) = space_row {
                if !(32..=4096).contains(&dims) {
                    return Err(ApiError::Internal(format!(
                        "invalid embedding space dimensions {dims}"
                    )));
                }

                sqlx::query("SET LOCAL hnsw.iterative_scan = relaxed_order")
                    .execute(tx.as_conn())
                    .await?;
                sqlx::query("SET LOCAL hnsw.max_scan_tuples = 4000")
                    .execute(tx.as_conn())
                    .await?;

                let space_lit = space_uuid.hyphenated().to_string();
                let sql = format!(
                    "SELECT a1.id AS a_id, hit.b_id
                       FROM asset_embeddings ae1
                       JOIN assets a1 ON a1.id = ae1.asset_id
                       CROSS JOIN LATERAL (
                           SELECT ae2.asset_id AS b_id,
                                  ((ae2.embedding::halfvec({dims})) <=> (ae1.embedding::halfvec({dims})))::real AS dist
                             FROM asset_embeddings ae2
                             JOIN assets a2 ON a2.id = ae2.asset_id
                            WHERE ae2.embedding_space_id = '{space_lit}'::uuid
                              AND ae2.modality = 'image'
                              AND a2.owner_id = $1
                              AND a2.status = 'active'
                              AND a2.deleted_at IS NULL
                              AND a2.visibility <> 'locked'
                              AND a2.id <> a1.id
                            ORDER BY (ae2.embedding::halfvec({dims})) <=> (ae1.embedding::halfvec({dims})) ASC
                            LIMIT 32
                       ) hit
                      WHERE ae1.embedding_space_id = '{space_lit}'::uuid
                        AND ae1.modality = 'image'
                        AND a1.owner_id = $1
                        AND a1.status = 'active'
                        AND a1.deleted_at IS NULL
                        AND a1.visibility <> 'locked'
                        AND a1.id < hit.b_id
                        AND hit.dist <= $2"
                );

                let pairs: Vec<(Uuid, Uuid)> = sqlx::query_as(sqlx::AssertSqlSafe(sql))
                    .bind(owner_uuid)
                    .bind(max_clip_dist)
                    .fetch_all(tx.as_conn())
                    .await?;

                for (a, b) in pairs {
                    let pair = if a < b { (a, b) } else { (b, a) };
                    if !dismissed_pairs.contains(&pair) {
                        candidate_edges.insert(pair);
                    }
                }
            } else if options.space_id.is_some() {
                return Err(ApiError::NotFound("embedding space not found".into()));
            }
        }

        // 2) pHash Hamming distance <= max_phash_distance
        if let Some(max_hamming) = options.max_phash_distance {
            let phash_rows: Vec<(Uuid, i64)> = sqlx::query_as(
                "SELECT id, phash
                   FROM assets
                  WHERE owner_id = $1
                    AND status = 'active'
                    AND deleted_at IS NULL
                    AND visibility <> 'locked'
                    AND phash IS NOT NULL
                  ORDER BY id ASC",
            )
            .bind(owner_uuid)
            .fetch_all(tx.as_conn())
            .await?;

            for i in 0..phash_rows.len() {
                let (id_a, ph_a) = phash_rows[i];
                for &(id_b, ph_b) in &phash_rows[(i + 1)..] {
                    let dist = (ph_a ^ ph_b).count_ones();
                    if dist <= max_hamming {
                        let pair = if id_a < id_b {
                            (id_a, id_b)
                        } else {
                            (id_b, id_a)
                        };
                        if !dismissed_pairs.contains(&pair) {
                            candidate_edges.insert(pair);
                        }
                    }
                }
            }
        }

        // Clear existing duplicate_id on active non-locked assets of this owner before reassigning
        sqlx::query(
            "UPDATE assets
                SET duplicate_id = NULL
              WHERE owner_id = $1 AND duplicate_id IS NOT NULL",
        )
        .bind(owner_uuid)
        .execute(tx.as_conn())
        .await?;

        // Build connected components via Union-Find
        let mut nodes: Vec<Uuid> = Vec::new();
        let mut idx_map: HashMap<Uuid, usize> = HashMap::new();
        for &(a, b) in &candidate_edges {
            if let std::collections::hash_map::Entry::Vacant(e) = idx_map.entry(a) {
                e.insert(nodes.len());
                nodes.push(a);
            }
            if let std::collections::hash_map::Entry::Vacant(e) = idx_map.entry(b) {
                e.insert(nodes.len());
                nodes.push(b);
            }
        }

        let mut uf = UnionFind::new(nodes.len());
        for &(a, b) in &candidate_edges {
            uf.union(idx_map[&a], idx_map[&b]);
        }

        let mut comps: HashMap<usize, Vec<Uuid>> = HashMap::new();
        for (i, &node_id) in nodes.iter().enumerate() {
            comps.entry(uf.find(i)).or_default().push(node_id);
        }

        for member_ids in comps.into_values() {
            if member_ids.len() < 2 {
                continue;
            }
            let dup_id = Uuid::now_v7();
            sqlx::query(
                "UPDATE assets
                    SET duplicate_id = $1
                  WHERE id = ANY($2) AND owner_id = $3",
            )
            .bind(dup_id)
            .bind(&member_ids)
            .bind(owner_uuid)
            .execute(tx.as_conn())
            .await?;
        }

        tx.commit().await?;
        self.list_duplicates(owner_id).await
    }

    /// List all duplicate clusters currently assigned for `owner_id`.
    pub async fn list_duplicates(&self, owner_id: UserId) -> ApiResult<Vec<DuplicateGroupDto>> {
        let rows = sqlx::query(
            "SELECT id, duplicate_id, original_file_name, file_size_in_bytes,
                    width, height, local_date_time
               FROM assets
              WHERE owner_id = $1
                AND duplicate_id IS NOT NULL
                AND status = 'active'
                AND deleted_at IS NULL
                AND visibility <> 'locked'
              ORDER BY duplicate_id ASC, file_size_in_bytes DESC, local_date_time ASC, id ASC",
        )
        .bind(owner_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let mut grouped: Vec<DuplicateGroupDto> = Vec::new();
        let mut group_idx: HashMap<Uuid, usize> = HashMap::new();

        for r in rows {
            let dup_id: Uuid = r.get("duplicate_id");
            let summary = DuplicateAssetSummary {
                asset_id: AssetId::from_uuid(r.get("id")),
                original_file_name: r.get("original_file_name"),
                file_size_in_bytes: r.get("file_size_in_bytes"),
                width: r.get("width"),
                height: r.get("height"),
                local_date_time: r.get("local_date_time"),
            };

            if let Some(&pos) = group_idx.get(&dup_id) {
                grouped[pos].assets.push(summary);
            } else {
                group_idx.insert(dup_id, grouped.len());
                grouped.push(DuplicateGroupDto {
                    duplicate_id: dup_id,
                    assets: vec![summary],
                });
            }
        }

        grouped.retain(|g| g.assets.len() >= 2);
        Ok(grouped)
    }

    /// Dismiss a duplicate group so those assets are ungrouped and not re-paired together.
    pub async fn dismiss_duplicate(
        &self,
        owner_id: UserId,
        duplicate_id: Uuid,
    ) -> ApiResult<()> {
        let owner_uuid = owner_id.into_inner();
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::DuplicateDetection,
            uuid_lock_key(owner_uuid),
        )
        .await?;

        let asset_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM assets WHERE owner_id = $1 AND duplicate_id = $2",
        )
        .bind(owner_uuid)
        .bind(duplicate_id)
        .fetch_all(tx.as_conn())
        .await?;

        if asset_ids.is_empty() {
            return Err(ApiError::NotFound(format!(
                "duplicate group {duplicate_id} not found"
            )));
        }

        // Record dismissed peers in asset_metadata so future detection skips these pairs
        for &aid in &asset_ids {
            let existing: Option<serde_json::Value> = sqlx::query_scalar(
                "SELECT value FROM asset_metadata WHERE asset_id = $1 AND key = 'duplicate_dismissed'",
            )
            .bind(aid)
            .fetch_optional(tx.as_conn())
            .await?;

            let mut peers: HashSet<Uuid> = existing
                .and_then(|v| serde_json::from_value::<Vec<Uuid>>(v).ok())
                .unwrap_or_default()
                .into_iter()
                .collect();

            for &other in &asset_ids {
                if other != aid {
                    peers.insert(other);
                }
            }
            let val = serde_json::to_value(peers.into_iter().collect::<Vec<_>>())
                .map_err(|e| ApiError::Internal(format!("serialize dismissed peers: {e}")))?;

            sqlx::query(
                "INSERT INTO asset_metadata (asset_id, key, value)
                 VALUES ($1, 'duplicate_dismissed', $2)
                 ON CONFLICT (asset_id, key) DO UPDATE SET value = EXCLUDED.value",
            )
            .bind(aid)
            .bind(val)
            .execute(tx.as_conn())
            .await?;
        }

        sqlx::query(
            "UPDATE assets
                SET duplicate_id = NULL
              WHERE owner_id = $1 AND duplicate_id = $2",
        )
        .bind(owner_uuid)
        .bind(duplicate_id)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(())
    }

    /// Resolve a duplicate group by keeping `keep_asset_id` and applying `action`
    /// (`Trash`, `Delete`, or `KeepAll`) to the remaining members.
    pub async fn resolve_duplicates(
        &self,
        owner_id: UserId,
        duplicate_id: Uuid,
        keep_asset_id: AssetId,
        action: DuplicateResolutionAction,
    ) -> ApiResult<u64> {
        let owner_uuid = owner_id.into_inner();
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::DuplicateDetection,
            uuid_lock_key(owner_uuid),
        )
        .await?;

        let group_assets: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM assets
              WHERE owner_id = $1 AND duplicate_id = $2 AND status = 'active' AND visibility <> 'locked'",
        )
        .bind(owner_uuid)
        .bind(duplicate_id)
        .fetch_all(tx.as_conn())
        .await?;

        if group_assets.is_empty() {
            return Err(ApiError::NotFound(format!(
                "duplicate group {duplicate_id} not found"
            )));
        }

        if !group_assets.contains(&keep_asset_id.into_inner()) {
            return Err(ApiError::BadRequest(
                "keep_asset_id does not belong to this duplicate group".into(),
            ));
        }

        let affected = match action {
            DuplicateResolutionAction::KeepAll => {
                let res = sqlx::query(
                    "UPDATE assets SET duplicate_id = NULL WHERE owner_id = $1 AND duplicate_id = $2",
                )
                .bind(owner_uuid)
                .bind(duplicate_id)
                .execute(tx.as_conn())
                .await?;
                res.rows_affected()
            }
            DuplicateResolutionAction::Trash => {
                sqlx::query("UPDATE assets SET duplicate_id = NULL WHERE id = $1 AND owner_id = $2")
                    .bind(keep_asset_id.into_inner())
                    .bind(owner_uuid)
                    .execute(tx.as_conn())
                    .await?;

                let res = sqlx::query(
                    "UPDATE assets
                        SET status = 'trashed',
                            deleted_at = clock_timestamp(),
                            duplicate_id = NULL
                      WHERE owner_id = $1
                        AND duplicate_id = $2
                        AND id <> $3",
                )
                .bind(owner_uuid)
                .bind(duplicate_id)
                .bind(keep_asset_id.into_inner())
                .execute(tx.as_conn())
                .await?;
                res.rows_affected()
            }
            DuplicateResolutionAction::Delete => {
                sqlx::query("UPDATE assets SET duplicate_id = NULL WHERE id = $1 AND owner_id = $2")
                    .bind(keep_asset_id.into_inner())
                    .bind(owner_uuid)
                    .execute(tx.as_conn())
                    .await?;

                let res = sqlx::query(
                    "UPDATE assets
                        SET status = 'deleted',
                            deleted_at = clock_timestamp(),
                            duplicate_id = NULL
                      WHERE owner_id = $1
                        AND duplicate_id = $2
                        AND id <> $3",
                )
                .bind(owner_uuid)
                .bind(duplicate_id)
                .bind(keep_asset_id.into_inner())
                .execute(tx.as_conn())
                .await?;
                res.rows_affected()
            }
        };

        tx.commit().await?;
        Ok(affected)
    }
}

struct UnionFind {
    parent: Vec<usize>,
    rank: Vec<u8>,
}

impl UnionFind {
    fn new(n: usize) -> Self {
        Self {
            parent: (0..n).collect(),
            rank: vec![0; n],
        }
    }

    fn find(&mut self, mut x: usize) -> usize {
        while self.parent[x] != x {
            self.parent[x] = self.parent[self.parent[x]];
            x = self.parent[x];
        }
        x
    }

    fn union(&mut self, a: usize, b: usize) {
        let mut ra = self.find(a);
        let mut rb = self.find(b);
        if ra == rb {
            return;
        }
        if self.rank[ra] < self.rank[rb] {
            std::mem::swap(&mut ra, &mut rb);
        }
        self.parent[rb] = ra;
        if self.rank[ra] == self.rank[rb] {
            self.rank[ra] += 1;
        }
    }
}
