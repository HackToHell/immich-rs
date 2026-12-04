use half::f16;
use immich_core::{
    AiModelId, ApiError, ApiResult, AssetId, ClusterGroupId, DetectedFaceOutput, EmbeddingSpaceId,
    FaceId, PersonGroupId, Principal, UserId,
};
use immich_db::{advisory_xact_lock, uuid_lock_key, Db, LockNamespace, Tx};
use pgvector::HalfVector;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{HashMap, HashSet, VecDeque};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClusteringResult {
    pub assigned_to_existing: usize,
    pub new_clusters: usize,
    pub clustered_faces: usize,
    pub noise_faces: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeResult {
    pub merge_ids: Vec<Uuid>,
    pub target_person_group_id: PersonGroupId,
    pub moved_faces: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UndoMergeResult {
    pub merge_id: Uuid,
    pub source_person_group_id: PersonGroupId,
    pub target_person_group_id: PersonGroupId,
    pub restored_faces: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ProfileSnapshot {
    owner_id: Uuid,
    person_group_id: Uuid,
    cluster_group_id: Uuid,
    name: String,
    thumbnail_path: String,
    face_asset_id: Option<Uuid>,
    birth_date: Option<chrono::NaiveDate>,
    is_hidden: bool,
    is_favorite: bool,
    color: Option<String>,
}

#[derive(Clone)]
pub struct FaceClusteringService {
    db: Db,
}

impl FaceClusteringService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    /// Persist detected faces (`asset_faces`) and their `HalfVector` embeddings (`face_embeddings`).
    pub async fn store_detected_faces(
        &self,
        asset_id: AssetId,
        space_id: EmbeddingSpaceId,
        model_id: AiModelId,
        faces: &[DetectedFaceOutput],
    ) -> ApiResult<Vec<FaceId>> {
        if faces.is_empty() {
            return Ok(Vec::new());
        }

        let dims: i32 = sqlx::query_scalar(
            "SELECT dimensions FROM embedding_spaces WHERE id = $1",
        )
        .bind(space_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("embedding space {space_id} not found")))?;

        for (i, face) in faces.iter().enumerate() {
            if face.embedding.len() != dims as usize
                || face.embedding.iter().any(|v| !v.is_finite())
            {
                return Err(ApiError::BadRequest(format!(
                    "face[{i}] embedding invalid or dimension mismatch (expected {dims}, got {})",
                    face.embedding.len()
                )));
            }
        }

        let mut tx = self.db.begin().await?;

        let asset_exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM assets WHERE id = $1 AND status <> 'deleted')",
        )
        .bind(asset_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        if !asset_exists {
            return Err(ApiError::NotFound(format!("asset {asset_id} not found")));
        }

        // Remove prior machine-learning faces on this asset so re-running face detection is idempotent
        sqlx::query(
            "DELETE FROM asset_faces WHERE asset_id = $1 AND source_type = 'machine-learning'",
        )
        .bind(asset_id.into_inner())
        .execute(tx.as_conn())
        .await?;

        let mut created_ids = Vec::with_capacity(faces.len());

        for face in faces {
            let face_id = FaceId::new();
            sqlx::query(
                "INSERT INTO asset_faces (
                    id, asset_id, image_width, image_height,
                    bounding_box_x1, bounding_box_y1, bounding_box_x2, bounding_box_y2,
                    detector_score, source_type
                 ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'machine-learning')",
            )
            .bind(face_id.into_inner())
            .bind(asset_id.into_inner())
            .bind(face.image_width)
            .bind(face.image_height)
            .bind(face.x1)
            .bind(face.y1)
            .bind(face.x2)
            .bind(face.y2)
            .bind(face.score)
            .execute(tx.as_conn())
            .await?;

            let hv = HalfVector::from_f32_slice(&face.embedding);
            sqlx::query(
                "INSERT INTO face_embeddings (
                    face_id, embedding_space_id, ai_model_id, embedding
                 ) VALUES ($1, $2, $3, $4)
                 ON CONFLICT (face_id, embedding_space_id)
                 DO UPDATE SET ai_model_id = EXCLUDED.ai_model_id, embedding = EXCLUDED.embedding",
            )
            .bind(face_id.into_inner())
            .bind(space_id.into_inner())
            .bind(model_id.into_inner())
            .bind(&hv)
            .execute(tx.as_conn())
            .await?;

            created_ids.push(face_id);
        }

        tx.commit().await?;
        Ok(created_ids)
    }

    /// Cluster unassigned faces inside `cluster_group_id` under `LockNamespace::ClusterGroup`.
    /// 1) Assigns unassigned faces to nearest existing `person_group_centroids` within `max_distance`.
    /// 2) Runs cosine DBSCAN over remaining unassigned faces to form new `person_groups`.
    /// 3) Creates `person_profiles` for users in the cluster group.
    /// 4) Batch-updates `person_group_centroids`.
    pub async fn cluster_group_faces(
        &self,
        cluster_group_id: ClusterGroupId,
        space_id: EmbeddingSpaceId,
        max_distance: f32,
        min_faces: u32,
    ) -> ApiResult<ClusteringResult> {
        if !(0.0..=2.0).contains(&max_distance) || !max_distance.is_finite() {
            return Err(ApiError::BadRequest(format!(
                "max_distance must be in [0.0, 2.0], got {max_distance}"
            )));
        }
        let min_pts = min_faces.max(1) as usize;

        let mut tx = self.db.begin_long().await?;
        advisory_xact_lock(
            &mut tx,
            LockNamespace::ClusterGroup,
            uuid_lock_key(cluster_group_id.into_inner()),
        )
        .await?;

        // Load unassigned, visible, non-deleted, non-locked faces in this cluster group
        let face_rows = sqlx::query(
            "SELECT af.id, af.owner_id, fe.embedding
               FROM asset_faces af
               JOIN face_embeddings fe
                 ON fe.face_id = af.id AND fe.embedding_space_id = $2
              WHERE af.cluster_group_id = $1
                AND af.person_group_id IS NULL
                AND af.deleted_at IS NULL
                AND af.is_visible = true
                AND af.asset_visibility <> 'locked'
                AND af.asset_deleted_at IS NULL
              ORDER BY af.id ASC",
        )
        .bind(cluster_group_id.into_inner())
        .bind(space_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        if face_rows.is_empty() {
            tx.commit().await?;
            return Ok(ClusteringResult {
                assigned_to_existing: 0,
                new_clusters: 0,
                clustered_faces: 0,
                noise_faces: 0,
            });
        }

        struct FaceSample {
            id: Uuid,
            owner_id: Uuid,
            vec: Vec<f32>,
        }

        let faces: Vec<FaceSample> = face_rows
            .into_iter()
            .map(|r| {
                let hv: HalfVector = r.get("embedding");
                FaceSample {
                    id: r.get("id"),
                    owner_id: r.get("owner_id"),
                    vec: halfvec_to_f32(&hv),
                }
            })
            .collect();

        // Load existing centroids in this cluster group & embedding space
        let centroid_rows = sqlx::query(
            "SELECT pgc.person_group_id, pgc.centroid
               FROM person_group_centroids pgc
               JOIN person_groups pg ON pg.id = pgc.person_group_id
              WHERE pg.cluster_group_id = $1
                AND pgc.embedding_space_id = $2",
        )
        .bind(cluster_group_id.into_inner())
        .bind(space_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        let existing_centroids: Vec<(Uuid, Vec<f32>)> = centroid_rows
            .into_iter()
            .map(|r| {
                let hv: HalfVector = r.get("centroid");
                (r.get("person_group_id"), halfvec_to_f32(&hv))
            })
            .collect();

        let mut assignments: Vec<(Uuid, Uuid, Uuid)> = Vec::new(); // (face_id, owner_id, person_group_id)
        let mut remaining_indices: Vec<usize> = Vec::new();
        let mut affected_groups: HashSet<Uuid> = HashSet::new();

        // 1) Assign to nearest existing centroid within max_distance
        for (idx, face) in faces.iter().enumerate() {
            let mut best_group: Option<(Uuid, f32)> = None;
            for (pg_id, centroid) in &existing_centroids {
                let d = cosine_distance(&face.vec, centroid);
                if d <= max_distance && best_group.is_none_or(|(_, bd)| d < bd) {
                    best_group = Some((*pg_id, d));
                }
            }
            if let Some((pg_id, _)) = best_group {
                assignments.push((face.id, face.owner_id, pg_id));
                affected_groups.insert(pg_id);
            } else {
                remaining_indices.push(idx);
            }
        }
        let assigned_to_existing = assignments.len();

        // 2) Cosine DBSCAN on remaining unassigned faces
        let rem_vecs: Vec<&[f32]> = remaining_indices
            .iter()
            .map(|&i| faces[i].vec.as_slice())
            .collect();
        let dbscan_clusters = cosine_dbscan(&rem_vecs, max_distance, min_pts);

        let mut new_clusters = 0usize;
        let mut clustered_in_new = 0usize;

        for cluster in dbscan_clusters {
            let pg_id = Uuid::now_v7();
            sqlx::query("INSERT INTO person_groups (id, cluster_group_id) VALUES ($1, $2)")
                .bind(pg_id)
                .bind(cluster_group_id.into_inner())
                .execute(tx.as_conn())
                .await?;

            new_clusters += 1;
            affected_groups.insert(pg_id);

            for rem_pos in cluster {
                let face = &faces[remaining_indices[rem_pos]];
                assignments.push((face.id, face.owner_id, pg_id));
                clustered_in_new += 1;
            }
        }

        let clustered_faces = assignments.len();
        let noise_faces = remaining_indices.len().saturating_sub(clustered_in_new);

        // 3) Batch-apply face assignments
        if !assignments.is_empty() {
            let face_ids: Vec<Uuid> = assignments.iter().map(|(fid, _, _)| *fid).collect();
            let pg_ids: Vec<Uuid> = assignments.iter().map(|(_, _, pg)| *pg).collect();
            sqlx::query(
                "UPDATE asset_faces AS af
                    SET person_group_id = u.pg_id
                   FROM unnest($1::uuid[], $2::uuid[]) AS u(face_id, pg_id)
                  WHERE af.id = u.face_id",
            )
            .bind(&face_ids)
            .bind(&pg_ids)
            .execute(tx.as_conn())
            .await?;
        }

        // 4) Ensure person_profiles exist for all active users in this cluster group
        let cluster_users: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM users WHERE cluster_group_id = $1 AND status = 'active' AND deleted_at IS NULL",
        )
        .bind(cluster_group_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        let mut rep_face_by_owner_group: HashMap<(Uuid, Uuid), Uuid> = HashMap::new();
        for &(fid, owner_id, pg_id) in &assignments {
            rep_face_by_owner_group.entry((owner_id, pg_id)).or_insert(fid);
        }

        for &pg_id in &affected_groups {
            for &uid in &cluster_users {
                let face_asset_id = rep_face_by_owner_group.get(&(uid, pg_id)).copied();
                sqlx::query(
                    "INSERT INTO person_profiles (
                        owner_id, person_group_id, cluster_group_id, face_asset_id
                     ) VALUES ($1, $2, $3, $4)
                     ON CONFLICT (owner_id, person_group_id) DO UPDATE
                        SET face_asset_id = COALESCE(person_profiles.face_asset_id, EXCLUDED.face_asset_id)",
                )
                .bind(uid)
                .bind(pg_id)
                .bind(cluster_group_id.into_inner())
                .bind(face_asset_id)
                .execute(tx.as_conn())
                .await?;
            }
        }

        // 5) Batch-update person_group_centroids for all affected groups
        let affected_vec: Vec<Uuid> = affected_groups.into_iter().collect();
        recompute_centroids_for_groups(&mut tx, &affected_vec, Some(space_id.into_inner()))
            .await?;

        tx.commit().await?;

        Ok(ClusteringResult {
            assigned_to_existing,
            new_clusters,
            clustered_faces,
            noise_faces,
        })
    }

    /// Merge `source_ids` into `target_id` inside `LockNamespace::ClusterGroup`.
    /// Records per-face ledger in `person_group_merges` + `person_group_merge_faces`,
    /// moves faces, removes source `person_groups`, and updates centroids.
    pub async fn merge_person_groups(
        &self,
        principal: &Principal,
        target_id: PersonGroupId,
        source_ids: &[PersonGroupId],
    ) -> ApiResult<MergeResult> {
        if source_ids.is_empty() {
            return Err(ApiError::BadRequest(
                "at least one source person group is required".into(),
            ));
        }

        let mut dedup_sources: Vec<Uuid> = Vec::with_capacity(source_ids.len());
        let mut seen = HashSet::new();
        for &sid in source_ids {
            if sid == target_id {
                return Err(ApiError::BadRequest(
                    "cannot merge a person group into itself".into(),
                ));
            }
            if seen.insert(sid.into_inner()) {
                dedup_sources.push(sid.into_inner());
            }
        }

        let cg_id = principal.cluster_group_id.into_inner();
        let target_uuid = target_id.into_inner();

        let mut tx = self.db.begin().await?;
        advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

        // Verify target belongs to caller's cluster group
        let target_ok: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM person_groups WHERE id = $1 AND cluster_group_id = $2)",
        )
        .bind(target_uuid)
        .bind(cg_id)
        .fetch_one(tx.as_conn())
        .await?;
        if !target_ok {
            return Err(ApiError::NotFound(format!(
                "target person group {target_id} not found in cluster group"
            )));
        }

        // Verify ALL sources belong to caller's cluster group
        let valid_sources: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM person_groups WHERE id = ANY($1) AND cluster_group_id = $2",
        )
        .bind(&dedup_sources)
        .bind(cg_id)
        .fetch_one(tx.as_conn())
        .await?;
        if valid_sources as usize != dedup_sources.len() {
            return Err(ApiError::NotFound(
                "one or more source person groups not found in cluster group".into(),
            ));
        }

        let mut merge_ids = Vec::with_capacity(dedup_sources.len());
        let mut total_moved_faces = 0usize;

        for source_uuid in dedup_sources {
            let profile_rows = sqlx::query(
                "SELECT owner_id, person_group_id, cluster_group_id, name, thumbnail_path,
                        face_asset_id, birth_date, is_hidden, is_favorite, color
                   FROM person_profiles
                  WHERE person_group_id = $1 AND cluster_group_id = $2",
            )
            .bind(source_uuid)
            .bind(cg_id)
            .fetch_all(tx.as_conn())
            .await?;

            let snapshots: Vec<ProfileSnapshot> = profile_rows
                .into_iter()
                .map(|r| ProfileSnapshot {
                    owner_id: r.get("owner_id"),
                    person_group_id: r.get("person_group_id"),
                    cluster_group_id: r.get("cluster_group_id"),
                    name: r.get("name"),
                    thumbnail_path: r.get("thumbnail_path"),
                    face_asset_id: r.get("face_asset_id"),
                    birth_date: r.get("birth_date"),
                    is_hidden: r.get("is_hidden"),
                    is_favorite: r.get("is_favorite"),
                    color: r.get("color"),
                })
                .collect();

            let prev_profiles_json = serde_json::to_value(&snapshots)
                .map_err(|e| ApiError::Internal(format!("serialize profiles: {e}")))?;

            let merge_id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO person_group_merges (
                    id, cluster_group_id, source_person_group_id, target_person_group_id,
                    merged_by_user_id, previous_profiles
                 ) VALUES ($1, $2, $3, $4, $5, $6)",
            )
            .bind(merge_id)
            .bind(cg_id)
            .bind(source_uuid)
            .bind(target_uuid)
            .bind(principal.user_id.into_inner())
            .bind(&prev_profiles_json)
            .execute(tx.as_conn())
            .await?;

            // Snapshot & move every face currently assigned to source_uuid
            let face_ids: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM asset_faces WHERE person_group_id = $1 AND cluster_group_id = $2",
            )
            .bind(source_uuid)
            .bind(cg_id)
            .fetch_all(tx.as_conn())
            .await?;

            if !face_ids.is_empty() {
                sqlx::query(
                    "INSERT INTO person_group_merge_faces (merge_id, face_id, previous_person_group_id)
                     SELECT $1, fid, $2 FROM unnest($3::uuid[]) AS fid",
                )
                .bind(merge_id)
                .bind(source_uuid)
                .bind(&face_ids)
                .execute(tx.as_conn())
                .await?;

                sqlx::query(
                    "UPDATE asset_faces
                        SET person_group_id = $1
                      WHERE id = ANY($2)",
                )
                .bind(target_uuid)
                .bind(&face_ids)
                .execute(tx.as_conn())
                .await?;

                total_moved_faces += face_ids.len();
            }

            // Delete source person_group (cascades its profiles & centroids; faces are already moved)
            sqlx::query("DELETE FROM person_groups WHERE id = $1 AND cluster_group_id = $2")
                .bind(source_uuid)
                .bind(cg_id)
                .execute(tx.as_conn())
                .await?;

            merge_ids.push(merge_id);
        }

        recompute_centroids_for_groups(&mut tx, &[target_uuid], None).await?;
        tx.commit().await?;

        Ok(MergeResult {
            merge_ids,
            target_person_group_id: target_id,
            moved_faces: total_moved_faces,
        })
    }

    /// Undo a merge recorded in `person_group_merges`, restoring ONLY faces still assigned to target.
    pub async fn undo_merge(
        &self,
        principal: &Principal,
        merge_id: Uuid,
    ) -> ApiResult<UndoMergeResult> {
        let cg_id = principal.cluster_group_id.into_inner();
        let mut tx = self.db.begin().await?;
        advisory_xact_lock(&mut tx, LockNamespace::ClusterGroup, uuid_lock_key(cg_id)).await?;

        let merge_row = sqlx::query(
            "SELECT source_person_group_id, target_person_group_id, previous_profiles
               FROM person_group_merges
              WHERE id = $1 AND cluster_group_id = $2
              FOR UPDATE",
        )
        .bind(merge_id)
        .bind(cg_id)
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("merge {merge_id} not found")))?;

        let source_uuid: Uuid = merge_row.get("source_person_group_id");
        let target_uuid: Uuid = merge_row.get("target_person_group_id");
        let prev_profiles_json: serde_json::Value = merge_row.get("previous_profiles");

        // Re-ensure source person_group exists
        sqlx::query(
            "INSERT INTO person_groups (id, cluster_group_id)
             VALUES ($1, $2)
             ON CONFLICT (id) DO NOTHING",
        )
        .bind(source_uuid)
        .bind(cg_id)
        .execute(tx.as_conn())
        .await?;

        // Restore ONLY faces still assigned to target_person_group_id
        let restored = sqlx::query(
            "UPDATE asset_faces af
                SET person_group_id = pmf.previous_person_group_id
               FROM person_group_merge_faces pmf
              WHERE pmf.merge_id = $1
                AND af.id = pmf.face_id
                AND af.person_group_id = $2",
        )
        .bind(merge_id)
        .bind(target_uuid)
        .execute(tx.as_conn())
        .await?;

        // Restore previous_profiles for source_person_group_id safely
        if let Ok(snapshots) = serde_json::from_value::<Vec<ProfileSnapshot>>(prev_profiles_json) {
            for snap in snapshots {
                let user_ok: bool = sqlx::query_scalar(
                    "SELECT EXISTS(SELECT 1 FROM users WHERE id = $1 AND cluster_group_id = $2)",
                )
                .bind(snap.owner_id)
                .bind(cg_id)
                .fetch_one(tx.as_conn())
                .await?;
                if !user_ok {
                    continue;
                }

                // Clear face_asset_id if that face no longer exists or belongs to a locked asset
                let valid_face: Option<Uuid> = if let Some(fid) = snap.face_asset_id {
                    sqlx::query_scalar(
                        "SELECT id FROM asset_faces
                          WHERE id = $1 AND deleted_at IS NULL AND asset_visibility <> 'locked'",
                    )
                    .bind(fid)
                    .fetch_optional(tx.as_conn())
                    .await?
                } else {
                    None
                };

                sqlx::query(
                    "INSERT INTO person_profiles (
                        owner_id, person_group_id, cluster_group_id, name, thumbnail_path,
                        face_asset_id, birth_date, is_hidden, is_favorite, color
                     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
                     ON CONFLICT (owner_id, person_group_id) DO NOTHING",
                )
                .bind(snap.owner_id)
                .bind(source_uuid)
                .bind(cg_id)
                .bind(snap.name)
                .bind(snap.thumbnail_path)
                .bind(valid_face)
                .bind(snap.birth_date)
                .bind(snap.is_hidden)
                .bind(snap.is_favorite)
                .bind(snap.color)
                .execute(tx.as_conn())
                .await?;
            }
        }

        // Remove consumed merge ledger row (cascades person_group_merge_faces)
        sqlx::query("DELETE FROM person_group_merges WHERE id = $1")
            .bind(merge_id)
            .execute(tx.as_conn())
            .await?;

        recompute_centroids_for_groups(&mut tx, &[target_uuid, source_uuid], None).await?;
        tx.commit().await?;

        Ok(UndoMergeResult {
            merge_id,
            source_person_group_id: PersonGroupId::from_uuid(source_uuid),
            target_person_group_id: PersonGroupId::from_uuid(target_uuid),
            restored_faces: restored.rows_affected() as usize,
        })
    }

    pub async fn get_centroid(
        &self,
        person_group_id: PersonGroupId,
        space_id: EmbeddingSpaceId,
    ) -> ApiResult<Option<(Vec<f32>, i32)>> {
        let row = sqlx::query(
            "SELECT centroid, sample_count
               FROM person_group_centroids
              WHERE person_group_id = $1 AND embedding_space_id = $2",
        )
        .bind(person_group_id.into_inner())
        .bind(space_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        Ok(row.map(|r| {
            let hv: HalfVector = r.get("centroid");
            let count: i32 = r.get("sample_count");
            (halfvec_to_f32(&hv), count)
        }))
    }

    pub async fn list_cluster_group_persons(
        &self,
        user_id: UserId,
        cluster_group_id: ClusterGroupId,
    ) -> ApiResult<Vec<PersonGroupId>> {
        let rows: Vec<Uuid> = sqlx::query_scalar(
            "SELECT pg.id
               FROM person_groups pg
               LEFT JOIN person_profiles pp
                 ON pp.person_group_id = pg.id AND pp.owner_id = $1
              WHERE pg.cluster_group_id = $2
                AND COALESCE(pp.is_hidden, false) = false
              ORDER BY pg.created_at ASC",
        )
        .bind(user_id.into_inner())
        .bind(cluster_group_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.into_iter().map(PersonGroupId::from_uuid).collect())
    }
}

async fn recompute_centroids_for_groups(
    tx: &mut Tx<'_>,
    group_ids: &[Uuid],
    only_space_id: Option<Uuid>,
) -> ApiResult<()> {
    if group_ids.is_empty() {
        return Ok(());
    }

    let rows = if let Some(sid) = only_space_id {
        sqlx::query(
            "SELECT af.person_group_id, fe.embedding_space_id, fe.embedding
               FROM asset_faces af
               JOIN face_embeddings fe ON fe.face_id = af.id
              WHERE af.person_group_id = ANY($1)
                AND fe.embedding_space_id = $2
                AND af.deleted_at IS NULL
                AND af.is_visible = true
                AND af.asset_visibility <> 'locked'
                AND af.asset_deleted_at IS NULL",
        )
        .bind(group_ids)
        .bind(sid)
        .fetch_all(tx.as_conn())
        .await?
    } else {
        sqlx::query(
            "SELECT af.person_group_id, fe.embedding_space_id, fe.embedding
               FROM asset_faces af
               JOIN face_embeddings fe ON fe.face_id = af.id
              WHERE af.person_group_id = ANY($1)
                AND af.deleted_at IS NULL
                AND af.is_visible = true
                AND af.asset_visibility <> 'locked'
                AND af.asset_deleted_at IS NULL",
        )
        .bind(group_ids)
        .fetch_all(tx.as_conn())
        .await?
    };

    let mut accum: HashMap<(Uuid, Uuid), (Vec<f32>, i32)> = HashMap::new();
    for r in rows {
        let pg_id: Uuid = r.get("person_group_id");
        let space_id: Uuid = r.get("embedding_space_id");
        let hv: HalfVector = r.get("embedding");
        let vec = halfvec_to_f32(&hv);
        accum
            .entry((pg_id, space_id))
            .and_modify(|(sum, count)| {
                for (a, b) in sum.iter_mut().zip(vec.iter()) {
                    *a += *b;
                }
                *count += 1;
            })
            .or_insert((vec, 1));
    }

    // Clear stale centroids for affected groups in the targeted space(s) when empty
    if let Some(sid) = only_space_id {
        sqlx::query(
            "DELETE FROM person_group_centroids
              WHERE person_group_id = ANY($1) AND embedding_space_id = $2",
        )
        .bind(group_ids)
        .bind(sid)
        .execute(tx.as_conn())
        .await?;
    } else {
        sqlx::query("DELETE FROM person_group_centroids WHERE person_group_id = ANY($1)")
            .bind(group_ids)
            .execute(tx.as_conn())
            .await?;
    }

    for ((pg_id, space_id), (mut sum, count)) in accum {
        l2_normalize_in_place(&mut sum);
        let centroid_hv = HalfVector::from_f32_slice(&sum);
        sqlx::query(
            "INSERT INTO person_group_centroids (
                person_group_id, embedding_space_id, centroid, sample_count, updated_at
             ) VALUES ($1, $2, $3, $4, clock_timestamp())
             ON CONFLICT (person_group_id, embedding_space_id)
             DO UPDATE SET
                centroid = EXCLUDED.centroid,
                sample_count = EXCLUDED.sample_count,
                updated_at = clock_timestamp()",
        )
        .bind(pg_id)
        .bind(space_id)
        .bind(&centroid_hv)
        .bind(count)
        .execute(tx.as_conn())
        .await?;
    }

    Ok(())
}

pub(crate) fn halfvec_to_f32(hv: &HalfVector) -> Vec<f32> {
    hv.as_slice().iter().map(|v: &f16| v.to_f32()).collect()
}

pub(crate) fn l2_normalize_in_place(vec: &mut [f32]) {
    let norm = vec.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > 1e-12 {
        for x in vec.iter_mut() {
            *x /= norm;
        }
    }
}

pub(crate) fn cosine_similarity(a: &[f32], b: &[f32]) -> f32 {
    if a.len() != b.len() || a.is_empty() {
        return 0.0;
    }
    let mut dot = 0.0_f32;
    let mut na = 0.0_f32;
    let mut nb = 0.0_f32;
    for (x, y) in a.iter().zip(b.iter()) {
        dot += x * y;
        na += x * x;
        nb += y * y;
    }
    let denom = (na.sqrt() * nb.sqrt()).max(1e-12);
    (dot / denom).clamp(-1.0, 1.0)
}

pub(crate) fn cosine_distance(a: &[f32], b: &[f32]) -> f32 {
    (1.0_f32 - cosine_similarity(a, b)).clamp(0.0, 2.0)
}

fn cosine_dbscan(points: &[&[f32]], eps: f32, min_pts: usize) -> Vec<Vec<usize>> {
    let n = points.len();
    if n == 0 {
        return Vec::new();
    }

    // State: None = unvisited, Some(0) = noise, Some(cluster_id >= 1) = cluster member
    let mut labels: Vec<Option<usize>> = vec![None; n];
    let mut clusters: Vec<Vec<usize>> = Vec::new();

    let region_query = |idx: usize| -> Vec<usize> {
        let p = points[idx];
        (0..n)
            .filter(|&j| cosine_distance(p, points[j]) <= eps)
            .collect()
    };

    for i in 0..n {
        if labels[i].is_some() {
            continue;
        }
        let neighbors = region_query(i);
        if neighbors.len() < min_pts {
            labels[i] = Some(0); // noise (may later be claimed as border point)
            continue;
        }

        let cluster_id = clusters.len() + 1;
        let mut members = Vec::new();
        labels[i] = Some(cluster_id);
        members.push(i);

        let mut queue: VecDeque<usize> = neighbors.into_iter().filter(|&j| j != i).collect();
        let mut queued: HashSet<usize> = queue.iter().copied().collect();
        queued.insert(i);

        while let Some(q) = queue.pop_front() {
            let prev = labels[q];
            if prev.is_none() || prev == Some(0) {
                labels[q] = Some(cluster_id);
                members.push(q);
            }
            if prev.is_some() {
                continue;
            }
            let q_neighbors = region_query(q);
            if q_neighbors.len() >= min_pts {
                for nb in q_neighbors {
                    if queued.insert(nb) {
                        queue.push_back(nb);
                    }
                }
            }
        }

        clusters.push(members);
    }

    clusters
}
