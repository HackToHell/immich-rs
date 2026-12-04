use crate::asset_service::fetch_assets_dtos_ordered;
use chrono::{DateTime, Utc};
use immich_core::dtos::AssetResponseDto;
use immich_core::{
    ApiError, ApiResult, AssetId, AssetType, Permission, Principal, StackId, UserId,
};
use immich_db::Db;
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::collections::{BTreeMap, HashSet};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StackResponseDto {
    pub id: StackId,
    pub primary_asset_id: AssetId,
    pub auto_stacked: bool,
    pub stack_reason: Option<String>,
    pub assets: Vec<AssetResponseDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PrimarySelectionStrategy {
    BestQuality,
    EditedFirst,
    RawFirst,
    Earliest,
}

impl PrimarySelectionStrategy {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::BestQuality => "best_quality",
            Self::EditedFirst => "edited_first",
            Self::RawFirst => "raw_first",
            Self::Earliest => "earliest",
        }
    }

    pub fn from_str_opt(s: &str) -> Option<Self> {
        match s {
            "best_quality" => Some(Self::BestQuality),
            "edited_first" => Some(Self::EditedFirst),
            "raw_first" => Some(Self::RawFirst),
            "earliest" => Some(Self::Earliest),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoStackRuleDto {
    pub id: Uuid,
    pub owner_id: UserId,
    pub name: String,
    pub enabled: bool,
    pub burst_window_ms: i32,
    pub max_total_span_ms: i32,
    pub max_phash_distance: i16,
    pub min_clip_similarity: f32,
    pub stack_mobile_edits: bool,
    pub stack_raw_jpeg: bool,
    pub primary_selection: PrimarySelectionStrategy,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertAutoStackRuleDto {
    pub id: Option<Uuid>,
    pub name: String,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_burst_window")]
    pub burst_window_ms: i32,
    #[serde(default = "default_max_span")]
    pub max_total_span_ms: i32,
    #[serde(default = "default_max_phash")]
    pub max_phash_distance: i16,
    #[serde(default = "default_min_clip")]
    pub min_clip_similarity: f32,
    #[serde(default = "default_true")]
    pub stack_mobile_edits: bool,
    #[serde(default = "default_true")]
    pub stack_raw_jpeg: bool,
    #[serde(default = "default_primary_selection")]
    pub primary_selection: PrimarySelectionStrategy,
}

fn default_true() -> bool {
    true
}
fn default_burst_window() -> i32 {
    3000
}
fn default_max_span() -> i32 {
    15000
}
fn default_max_phash() -> i16 {
    10
}
fn default_min_clip() -> f32 {
    0.92
}
fn default_primary_selection() -> PrimarySelectionStrategy {
    PrimarySelectionStrategy::BestQuality
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoStackRunResult {
    pub stacks_created: usize,
    pub assets_stacked: usize,
    pub stack_ids: Vec<StackId>,
}

#[derive(Clone)]
pub struct StackService {
    db: Db,
}

impl StackService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub async fn create_stack(
        &self,
        principal: &Principal,
        asset_ids: Vec<AssetId>,
    ) -> ApiResult<StackResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create stacks".into(),
            ));
        }
        if !principal.has_permission(Permission::StackCreate) {
            return Err(ApiError::Forbidden("missing stack.create permission".into()));
        }

        let mut seen = HashSet::new();
        let mut unique_ids = Vec::with_capacity(asset_ids.len());
        for id in asset_ids {
            if seen.insert(id) {
                unique_ids.push(id);
            }
        }
        if unique_ids.len() < 2 {
            return Err(ApiError::BadRequest(
                "at least 2 distinct assets are required to create a stack".into(),
            ));
        }

        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = unique_ids.iter().map(|id| id.into_inner()).collect();
        let primary_id = raw_ids[0];

        let mut tx = self.db.begin().await?;

        let rows = sqlx::query(
            "SELECT id, visibility, stack_id
               FROM assets
              WHERE id = ANY($1) AND owner_id = $2 AND status <> 'deleted'
              FOR UPDATE",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        if rows.len() != raw_ids.len() {
            return Err(ApiError::BadRequest(
                "one or more assets do not exist or are not owned by caller".into(),
            ));
        }

        let mut old_stacks = HashSet::new();
        for r in &rows {
            let vis: String = r.get("visibility");
            if vis == "locked" {
                return Err(ApiError::Forbidden(
                    "locked assets cannot be added to stacks".into(),
                ));
            }
            if let Some(sid) = r.get::<Option<Uuid>, _>("stack_id") {
                old_stacks.insert(sid);
            }
        }

        // Cleanly detach assets from any prior stacks before re-stacking
        for old_sid in old_stacks {
            detach_assets_from_stack(&mut tx, old_sid, &raw_ids).await?;
        }

        let stack_id = StackId::new();
        sqlx::query(
            "INSERT INTO stacks (id, owner_id, primary_asset_id, auto_stacked, stack_reason)
             VALUES ($1, $2, $3, false, 'manual')",
        )
        .bind(stack_id.into_inner())
        .bind(owner_id)
        .bind(primary_id)
        .execute(tx.as_conn())
        .await?;

        sqlx::query("UPDATE assets SET stack_id = $1 WHERE id = ANY($2) AND owner_id = $3")
            .bind(stack_id.into_inner())
            .bind(&raw_ids)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        self.get_stack(principal, stack_id).await
    }

    pub async fn get_stack(
        &self,
        principal: &Principal,
        stack_id: StackId,
    ) -> ApiResult<StackResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden("shared links cannot read stacks".into()));
        }
        if !principal.has_permission(Permission::StackRead) {
            return Err(ApiError::Forbidden("missing stack.read permission".into()));
        }

        let row = sqlx::query(
            "SELECT id, primary_asset_id, auto_stacked, stack_reason
               FROM stacks
              WHERE id = $1 AND owner_id = $2",
        )
        .bind(stack_id.into_inner())
        .bind(principal.user_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound("Stack not found".into()))?;

        let primary_id: Uuid = row.get("primary_asset_id");
        let member_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id
               FROM assets
              WHERE stack_id = $1 AND status <> 'deleted' AND visibility <> 'locked'
              ORDER BY (id = $2) DESC, local_date_time ASC, id ASC",
        )
        .bind(stack_id.into_inner())
        .bind(primary_id)
        .fetch_all(self.db.pool())
        .await?;

        let assets = fetch_assets_dtos_ordered(self.db.pool(), &member_ids).await?;

        Ok(StackResponseDto {
            id: StackId::from_uuid(row.get("id")),
            primary_asset_id: AssetId::from_uuid(primary_id),
            auto_stacked: row.get("auto_stacked"),
            stack_reason: row.get("stack_reason"),
            assets,
        })
    }

    pub async fn search_stacks(
        &self,
        principal: &Principal,
        primary_asset_id: Option<AssetId>,
    ) -> ApiResult<Vec<StackResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot search stacks".into(),
            ));
        }
        if !principal.has_permission(Permission::StackRead) {
            return Err(ApiError::Forbidden("missing stack.read permission".into()));
        }

        let rows = sqlx::query(
            "SELECT id, primary_asset_id, auto_stacked, stack_reason
               FROM stacks
              WHERE owner_id = $1
                AND ($2::uuid IS NULL OR primary_asset_id = $2)
              ORDER BY created_at DESC",
        )
        .bind(principal.user_id.into_inner())
        .bind(primary_asset_id.map(|id| id.into_inner()))
        .fetch_all(self.db.pool())
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let sid = StackId::from_uuid(row.get("id"));
            let primary_id: Uuid = row.get("primary_asset_id");
            let member_ids: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id
                   FROM assets
                  WHERE stack_id = $1 AND status <> 'deleted' AND visibility <> 'locked'
                  ORDER BY (id = $2) DESC, local_date_time ASC, id ASC",
            )
            .bind(sid.into_inner())
            .bind(primary_id)
            .fetch_all(self.db.pool())
            .await?;

            let assets = fetch_assets_dtos_ordered(self.db.pool(), &member_ids).await?;
            out.push(StackResponseDto {
                id: sid,
                primary_asset_id: AssetId::from_uuid(primary_id),
                auto_stacked: row.get("auto_stacked"),
                stack_reason: row.get("stack_reason"),
                assets,
            });
        }
        Ok(out)
    }

    pub async fn update_stack(
        &self,
        principal: &Principal,
        stack_id: StackId,
        primary_asset_id: AssetId,
    ) -> ApiResult<StackResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update stacks".into(),
            ));
        }
        if !principal.has_permission(Permission::StackUpdate) {
            return Err(ApiError::Forbidden("missing stack.update permission".into()));
        }

        let owner_id = principal.user_id.into_inner();
        let mut tx = self.db.begin().await?;

        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM stacks WHERE id = $1 AND owner_id = $2)",
        )
        .bind(stack_id.into_inner())
        .bind(owner_id)
        .fetch_one(tx.as_conn())
        .await?;
        if !exists {
            return Err(ApiError::NotFound("Stack not found".into()));
        }

        let is_member: bool = sqlx::query_scalar(
            "SELECT EXISTS(
                SELECT 1 FROM assets
                 WHERE id = $1 AND stack_id = $2 AND owner_id = $3
                   AND status <> 'deleted' AND visibility <> 'locked'
            )",
        )
        .bind(primary_asset_id.into_inner())
        .bind(stack_id.into_inner())
        .bind(owner_id)
        .fetch_one(tx.as_conn())
        .await?;
        if !is_member {
            return Err(ApiError::BadRequest(
                "primaryAssetId must be an active member of this stack".into(),
            ));
        }

        sqlx::query("UPDATE stacks SET primary_asset_id = $2 WHERE id = $1")
            .bind(stack_id.into_inner())
            .bind(primary_asset_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        self.get_stack(principal, stack_id).await
    }

    pub async fn remove_asset_from_stack(
        &self,
        principal: &Principal,
        stack_id: StackId,
        asset_id: AssetId,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot modify stacks".into(),
            ));
        }
        if !principal.has_permission(Permission::StackUpdate) {
            return Err(ApiError::Forbidden("missing stack.update permission".into()));
        }

        let owner_id = principal.user_id.into_inner();
        let mut tx = self.db.begin().await?;

        let stack_row = sqlx::query(
            "SELECT primary_asset_id FROM stacks WHERE id = $1 AND owner_id = $2 FOR UPDATE",
        )
        .bind(stack_id.into_inner())
        .bind(owner_id)
        .fetch_optional(tx.as_conn())
        .await?
        .ok_or_else(|| ApiError::NotFound("Stack not found".into()))?;
        let primary_id: Uuid = stack_row.get("primary_asset_id");

        let members: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM assets WHERE stack_id = $1 AND owner_id = $2 ORDER BY local_date_time ASC, id ASC FOR UPDATE",
        )
        .bind(stack_id.into_inner())
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        let target = asset_id.into_inner();
        if !members.contains(&target) {
            return Err(ApiError::NotFound("Asset is not in this stack".into()));
        }

        // CRITICAL INVARIANT: record rejected pairs against all other stack members so auto-stack never re-stacks them
        for &other in &members {
            if other != target {
                insert_rejected_pair(&mut tx, owner_id, target, other).await?;
            }
        }

        let remaining: Vec<Uuid> = members.into_iter().filter(|&id| id != target).collect();
        if remaining.len() < 2 {
            // Dissolve stack when fewer than 2 members remain
            sqlx::query("DELETE FROM stacks WHERE id = $1")
                .bind(stack_id.into_inner())
                .execute(tx.as_conn())
                .await?;
            sqlx::query("UPDATE assets SET stack_id = NULL WHERE stack_id = $1")
                .bind(stack_id.into_inner())
                .execute(tx.as_conn())
                .await?;
        } else {
            if primary_id == target {
                sqlx::query("UPDATE stacks SET primary_asset_id = $2 WHERE id = $1")
                    .bind(stack_id.into_inner())
                    .bind(remaining[0])
                    .execute(tx.as_conn())
                    .await?;
            }
            sqlx::query("UPDATE assets SET stack_id = NULL WHERE id = $1")
                .bind(target)
                .execute(tx.as_conn())
                .await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn delete_stack(&self, principal: &Principal, stack_id: StackId) -> ApiResult<()> {
        let deleted = self.delete_stacks(principal, &[stack_id]).await?;
        if deleted == 0 {
            return Err(ApiError::NotFound("Stack not found".into()));
        }
        Ok(())
    }

    pub async fn delete_stacks(
        &self,
        principal: &Principal,
        stack_ids: &[StackId],
    ) -> ApiResult<u64> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete stacks".into(),
            ));
        }
        if !principal.has_permission(Permission::StackDelete) {
            return Err(ApiError::Forbidden("missing stack.delete permission".into()));
        }
        if stack_ids.is_empty() {
            return Ok(0);
        }

        let owner_id = principal.user_id.into_inner();
        let raw_ids: Vec<Uuid> = stack_ids.iter().map(|id| id.into_inner()).collect();
        let mut tx = self.db.begin().await?;

        let owned_stacks: Vec<Uuid> = sqlx::query_scalar(
            "SELECT id FROM stacks WHERE id = ANY($1) AND owner_id = $2 FOR UPDATE",
        )
        .bind(&raw_ids)
        .bind(owner_id)
        .fetch_all(tx.as_conn())
        .await?;

        if owned_stacks.len() != raw_ids.len() {
            return Err(ApiError::NotFound(
                "one or more stacks not found or not owned by caller".into(),
            ));
        }

        // CRITICAL INVARIANT: record all pairwise rejected pairs before dissolving stacks
        for &sid in &owned_stacks {
            let members: Vec<Uuid> = sqlx::query_scalar(
                "SELECT id FROM assets WHERE stack_id = $1 AND owner_id = $2",
            )
            .bind(sid)
            .bind(owner_id)
            .fetch_all(tx.as_conn())
            .await?;

            for i in 0..members.len() {
                for j in (i + 1)..members.len() {
                    insert_rejected_pair(&mut tx, owner_id, members[i], members[j]).await?;
                }
            }
        }

        let res = sqlx::query("DELETE FROM stacks WHERE id = ANY($1) AND owner_id = $2")
            .bind(&owned_stacks)
            .bind(owner_id)
            .execute(tx.as_conn())
            .await?;

        sqlx::query("UPDATE assets SET stack_id = NULL WHERE stack_id = ANY($1)")
            .bind(&owned_stacks)
            .execute(tx.as_conn())
            .await?;

        tx.commit().await?;
        Ok(res.rows_affected())
    }
}

async fn detach_assets_from_stack(
    tx: &mut immich_db::Tx<'_>,
    old_stack_id: Uuid,
    detaching_ids: &[Uuid],
) -> ApiResult<()> {
    let stack_row = sqlx::query("SELECT primary_asset_id FROM stacks WHERE id = $1 FOR UPDATE")
        .bind(old_stack_id)
        .fetch_optional(tx.as_conn())
        .await?;
    let Some(row) = stack_row else {
        return Ok(());
    };
    let primary_id: Uuid = row.get("primary_asset_id");
    let detach_set: HashSet<Uuid> = detaching_ids.iter().copied().collect();

    let remaining: Vec<Uuid> = sqlx::query_scalar(
        "SELECT id FROM assets WHERE stack_id = $1 ORDER BY local_date_time ASC, id ASC",
    )
    .bind(old_stack_id)
    .fetch_all(tx.as_conn())
    .await?
    .into_iter()
    .filter(|id| !detach_set.contains(id))
    .collect();

    if remaining.len() < 2 {
        sqlx::query("DELETE FROM stacks WHERE id = $1")
            .bind(old_stack_id)
            .execute(tx.as_conn())
            .await?;
        sqlx::query("UPDATE assets SET stack_id = NULL WHERE stack_id = $1")
            .bind(old_stack_id)
            .execute(tx.as_conn())
            .await?;
    } else if detach_set.contains(&primary_id) {
        sqlx::query("UPDATE stacks SET primary_asset_id = $2 WHERE id = $1")
            .bind(old_stack_id)
            .bind(remaining[0])
            .execute(tx.as_conn())
            .await?;
    }
    Ok(())
}

async fn insert_rejected_pair(
    tx: &mut immich_db::Tx<'_>,
    owner_id: Uuid,
    a: Uuid,
    b: Uuid,
) -> ApiResult<()> {
    if a == b {
        return Ok(());
    }
    let (lo, hi) = if a < b { (a, b) } else { (b, a) };
    sqlx::query(
        "INSERT INTO stack_rejected_pairs (owner_id, asset_a_id, asset_b_id)
         VALUES ($1, $2, $3)
         ON CONFLICT DO NOTHING",
    )
    .bind(owner_id)
    .bind(lo)
    .bind(hi)
    .execute(tx.as_conn())
    .await?;
    Ok(())
}

#[derive(Clone)]
pub struct AutoStackEngine {
    db: Db,
}

impl AutoStackEngine {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub async fn list_rules(&self, principal: &Principal) -> ApiResult<Vec<AutoStackRuleDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list auto-stack rules".into(),
            ));
        }
        if !principal.has_permission(Permission::StackRead) {
            return Err(ApiError::Forbidden("missing stack.read permission".into()));
        }

        let rows = sqlx::query(
            "SELECT id, owner_id, name, enabled, burst_window_ms, max_total_span_ms,
                    max_phash_distance, min_clip_similarity, stack_mobile_edits,
                    stack_raw_jpeg, primary_selection, created_at, updated_at
               FROM auto_stack_rules
              WHERE owner_id = $1
              ORDER BY created_at ASC, id ASC",
        )
        .bind(principal.user_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows.iter().map(row_to_rule_dto).collect())
    }

    pub async fn upsert_rule(
        &self,
        principal: &Principal,
        req: UpsertAutoStackRuleDto,
    ) -> ApiResult<AutoStackRuleDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot configure auto-stack rules".into(),
            ));
        }
        if !principal.has_permission(Permission::StackCreate) {
            return Err(ApiError::Forbidden("missing stack.create permission".into()));
        }
        validate_rule(&req)?;

        let owner_id = principal.user_id.into_inner();
        let row = if let Some(rule_id) = req.id {
            sqlx::query(
                "UPDATE auto_stack_rules
                    SET name = $3,
                        enabled = $4,
                        burst_window_ms = $5,
                        max_total_span_ms = $6,
                        max_phash_distance = $7,
                        min_clip_similarity = $8,
                        stack_mobile_edits = $9,
                        stack_raw_jpeg = $10,
                        primary_selection = $11,
                        updated_at = clock_timestamp()
                  WHERE id = $1 AND owner_id = $2
                 RETURNING id, owner_id, name, enabled, burst_window_ms, max_total_span_ms,
                           max_phash_distance, min_clip_similarity, stack_mobile_edits,
                           stack_raw_jpeg, primary_selection, created_at, updated_at",
            )
            .bind(rule_id)
            .bind(owner_id)
            .bind(req.name.trim())
            .bind(req.enabled)
            .bind(req.burst_window_ms)
            .bind(req.max_total_span_ms)
            .bind(req.max_phash_distance)
            .bind(req.min_clip_similarity)
            .bind(req.stack_mobile_edits)
            .bind(req.stack_raw_jpeg)
            .bind(req.primary_selection.as_str())
            .fetch_optional(self.db.pool())
            .await?
            .ok_or_else(|| ApiError::NotFound("Auto-stack rule not found".into()))?
        } else {
            let new_id = Uuid::now_v7();
            sqlx::query(
                "INSERT INTO auto_stack_rules (
                    id, owner_id, name, enabled, burst_window_ms, max_total_span_ms,
                    max_phash_distance, min_clip_similarity, stack_mobile_edits,
                    stack_raw_jpeg, primary_selection
                 ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
                 RETURNING id, owner_id, name, enabled, burst_window_ms, max_total_span_ms,
                           max_phash_distance, min_clip_similarity, stack_mobile_edits,
                           stack_raw_jpeg, primary_selection, created_at, updated_at",
            )
            .bind(new_id)
            .bind(owner_id)
            .bind(req.name.trim())
            .bind(req.enabled)
            .bind(req.burst_window_ms)
            .bind(req.max_total_span_ms)
            .bind(req.max_phash_distance)
            .bind(req.min_clip_similarity)
            .bind(req.stack_mobile_edits)
            .bind(req.stack_raw_jpeg)
            .bind(req.primary_selection.as_str())
            .fetch_one(self.db.pool())
            .await?
        };

        Ok(row_to_rule_dto(&row))
    }

    pub async fn delete_rule(&self, principal: &Principal, rule_id: Uuid) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete auto-stack rules".into(),
            ));
        }
        if !principal.has_permission(Permission::StackDelete) {
            return Err(ApiError::Forbidden("missing stack.delete permission".into()));
        }

        let res = sqlx::query("DELETE FROM auto_stack_rules WHERE id = $1 AND owner_id = $2")
            .bind(rule_id)
            .bind(principal.user_id.into_inner())
            .execute(self.db.pool())
            .await?;

        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound("Auto-stack rule not found".into()));
        }
        Ok(())
    }

    pub async fn run_auto_stack(&self, owner_id: UserId) -> ApiResult<AutoStackRunResult> {
        let owner_uuid = owner_id.into_inner();

        let all_rules_rows = sqlx::query(
            "SELECT id, owner_id, name, enabled, burst_window_ms, max_total_span_ms,
                    max_phash_distance, min_clip_similarity, stack_mobile_edits,
                    stack_raw_jpeg, primary_selection, created_at, updated_at
               FROM auto_stack_rules
              WHERE owner_id = $1
              ORDER BY created_at ASC, id ASC",
        )
        .bind(owner_uuid)
        .fetch_all(self.db.pool())
        .await?;

        let active_rule = if all_rules_rows.is_empty() {
            EffectiveRule::default()
        } else {
            let enabled: Vec<AutoStackRuleDto> = all_rules_rows
                .iter()
                .map(row_to_rule_dto)
                .filter(|r| r.enabled)
                .collect();
            if enabled.is_empty() {
                return Ok(AutoStackRunResult::default());
            }
            EffectiveRule::from(&enabled[0])
        };

        let rejected_rows: Vec<(Uuid, Uuid)> = sqlx::query_as(
            "SELECT asset_a_id, asset_b_id FROM stack_rejected_pairs WHERE owner_id = $1",
        )
        .bind(owner_uuid)
        .fetch_all(self.db.pool())
        .await?;
        let rejected_pairs: HashSet<(Uuid, Uuid)> = rejected_rows
            .into_iter()
            .map(|(a, b)| if a < b { (a, b) } else { (b, a) })
            .collect();

        let candidate_rows = sqlx::query(
            "SELECT a.id, a.type, a.original_file_name, a.file_size_in_bytes,
                    a.width, a.height, a.is_edited, a.phash,
                    a.file_created_at, a.local_date_time,
                    e.make, e.model, e.date_time_original, e.auto_stack_id
               FROM assets a
               LEFT JOIN asset_exif e ON e.asset_id = a.id
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.visibility <> 'locked'
                AND a.stack_id IS NULL
              ORDER BY COALESCE(e.date_time_original, a.local_date_time, a.file_created_at) ASC,
                       a.original_file_name ASC,
                       a.id ASC",
        )
        .bind(owner_uuid)
        .fetch_all(self.db.pool())
        .await?;

        if candidate_rows.len() < 2 {
            return Ok(AutoStackRunResult::default());
        }

        let candidates: Vec<CandidateAsset> = candidate_rows
            .iter()
            .map(|r| {
                let file_name: String = r.get("original_file_name");
                let (stem, ext) = split_stem_ext(&file_name);
                let (mobile_base_stem, is_edit_name) = normalize_mobile_edit_stem(&stem);
                let dto_ts: Option<DateTime<Utc>> = r.get("date_time_original");
                let local_ts: DateTime<Utc> = r.get("local_date_time");
                let created_ts: DateTime<Utc> = r.get("file_created_at");
                let ts = dto_ts.unwrap_or(local_ts);
                let _ = created_ts;
                let make: Option<String> = r.get("make");
                let model: Option<String> = r.get("model");
                let type_str: String = r.get("type");
                CandidateAsset {
                    id: r.get("id"),
                    asset_type: AssetType::from_str_opt(&type_str).unwrap_or(AssetType::Other),
                    file_size: r.get("file_size_in_bytes"),
                    width: r.get("width"),
                    height: r.get("height"),
                    is_edited: r.get::<bool, _>("is_edited") || is_edit_name,
                    phash: r.get("phash"),
                    ts,
                    make: make.map(|s| s.trim().to_ascii_lowercase()),
                    model: model.map(|s| s.trim().to_ascii_lowercase()),
                    auto_stack_id: r.get("auto_stack_id"),
                    stem,
                    ext,
                    mobile_base_stem,
                    is_edit_name,
                }
            })
            .collect();

        let mut assigned: HashSet<Uuid> = HashSet::new();
        let mut planned_stacks: Vec<(Vec<usize>, &'static str)> = Vec::new();

        // Tier 1: Mobile Edit stem match
        if active_rule.stack_mobile_edits {
            let mut by_base: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            for (idx, c) in candidates.iter().enumerate() {
                by_base
                    .entry(c.mobile_base_stem.clone())
                    .or_default()
                    .push(idx);
            }
            for (_stem, idxs) in by_base {
                if idxs.len() < 2 {
                    continue;
                }
                let has_edit = idxs
                    .iter()
                    .any(|&i| candidates[i].is_edit_name || candidates[i].is_edited);
                if !has_edit {
                    continue;
                }
                let group = filter_compatible_group(&idxs, &candidates, &assigned, &rejected_pairs);
                if group.len() >= 2
                    && group
                        .iter()
                        .any(|&i| candidates[i].is_edit_name || candidates[i].is_edited)
                {
                    for &i in &group {
                        assigned.insert(candidates[i].id);
                    }
                    planned_stacks.push((group, "mobile_edit"));
                }
            }
        }

        // Tier 2: RAW + JPEG same-stem / timestamp pair
        if active_rule.stack_raw_jpeg {
            let mut by_stem: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            for (idx, c) in candidates.iter().enumerate() {
                if assigned.contains(&c.id) || c.asset_type != AssetType::Image {
                    continue;
                }
                if is_raw_ext(&c.ext) || is_jpeg_or_heif_ext(&c.ext) {
                    by_stem.entry(c.stem.clone()).or_default().push(idx);
                }
            }
            for (_stem, idxs) in by_stem {
                if idxs.len() < 2 {
                    continue;
                }
                // Cluster within 60 seconds for same-stem RAW+JPEG so distinct years don't collide
                let mut i = 0;
                while i < idxs.len() {
                    let seed = idxs[i];
                    if assigned.contains(&candidates[seed].id) {
                        i += 1;
                        continue;
                    }
                    let mut cluster = vec![seed];
                    for &cand_idx in &idxs[(i + 1)..] {
                        if assigned.contains(&candidates[cand_idx].id) {
                            continue;
                        }
                        let dt_ms = (candidates[cand_idx].ts - candidates[seed].ts)
                            .num_milliseconds()
                            .abs();
                        if dt_ms <= 60_000
                            && !conflicts_with_group(
                                candidates[cand_idx].id,
                                &cluster,
                                &candidates,
                                &rejected_pairs,
                            )
                        {
                            cluster.push(cand_idx);
                        }
                    }
                    let has_raw = cluster.iter().any(|&idx| is_raw_ext(&candidates[idx].ext));
                    let has_std = cluster
                        .iter()
                        .any(|&idx| is_jpeg_or_heif_ext(&candidates[idx].ext));
                    if cluster.len() >= 2 && has_raw && has_std {
                        for &idx in &cluster {
                            assigned.insert(candidates[idx].id);
                        }
                        planned_stacks.push((cluster, "raw_jpeg"));
                    }
                    i += 1;
                }
            }

            // Secondary timestamp + camera match for RAW+JPEG with slightly different stems (<= 1000ms)
            let remaining_imgs: Vec<usize> = (0..candidates.len())
                .filter(|&i| {
                    !assigned.contains(&candidates[i].id)
                        && candidates[i].asset_type == AssetType::Image
                        && (is_raw_ext(&candidates[i].ext) || is_jpeg_or_heif_ext(&candidates[i].ext))
                })
                .collect();
            for pos in 0..remaining_imgs.len() {
                let a_idx = remaining_imgs[pos];
                if assigned.contains(&candidates[a_idx].id) {
                    continue;
                }
                let a = &candidates[a_idx];
                for &b_idx in &remaining_imgs[(pos + 1)..] {
                    if assigned.contains(&candidates[b_idx].id) {
                        continue;
                    }
                    let b = &candidates[b_idx];
                    let dt_ms = (b.ts - a.ts).num_milliseconds();
                    if dt_ms > 1000 {
                        break;
                    }
                    let one_raw_one_std = (is_raw_ext(&a.ext) && is_jpeg_or_heif_ext(&b.ext))
                        || (is_jpeg_or_heif_ext(&a.ext) && is_raw_ext(&b.ext));
                    if one_raw_one_std
                        && a.make.is_some()
                        && a.make == b.make
                        && a.model == b.model
                        && !is_pair_rejected(a.id, b.id, &rejected_pairs)
                    {
                        assigned.insert(a.id);
                        assigned.insert(b.id);
                        planned_stacks.push((vec![a_idx, b_idx], "raw_jpeg"));
                        break;
                    }
                }
            }
        }

        // Tier 3: EXIF auto_stack_id
        {
            let mut by_exif_stack: BTreeMap<String, Vec<usize>> = BTreeMap::new();
            for (idx, c) in candidates.iter().enumerate() {
                if assigned.contains(&c.id) {
                    continue;
                }
                if let Some(ref sid) = c.auto_stack_id {
                    let trimmed = sid.trim();
                    if !trimmed.is_empty() {
                        by_exif_stack
                            .entry(trimmed.to_string())
                            .or_default()
                            .push(idx);
                    }
                }
            }
            for (_sid, idxs) in by_exif_stack {
                let group = filter_compatible_group(&idxs, &candidates, &assigned, &rejected_pairs);
                if group.len() >= 2 {
                    for &i in &group {
                        assigned.insert(candidates[i].id);
                    }
                    planned_stacks.push((group, "exif_auto_stack_id"));
                }
            }
        }

        // Tier 4: Camera + temporal burst within burst_window_ms capped by max_total_span_ms AND phash Hamming distance <= max_phash_distance
        {
            let remaining_imgs: Vec<usize> = (0..candidates.len())
                .filter(|&i| {
                    !assigned.contains(&candidates[i].id)
                        && candidates[i].asset_type == AssetType::Image
                })
                .collect();

            for pos in 0..remaining_imgs.len() {
                let first_idx = remaining_imgs[pos];
                if assigned.contains(&candidates[first_idx].id) {
                    continue;
                }
                let first = &candidates[first_idx];
                if first.phash.is_none() {
                    continue;
                }

                let mut burst = vec![first_idx];
                let mut prev_idx = first_idx;

                for &cand_idx in &remaining_imgs[(pos + 1)..] {
                    if assigned.contains(&candidates[cand_idx].id) {
                        continue;
                    }
                    let cand = &candidates[cand_idx];
                    let total_span = (cand.ts - first.ts).num_milliseconds();
                    if total_span > active_rule.max_total_span_ms as i64 {
                        break;
                    }

                    // Camera must match when present on either asset (and match exactly between them)
                    if cand.make != first.make || cand.model != first.model {
                        continue;
                    }

                    let gap = (cand.ts - candidates[prev_idx].ts).num_milliseconds();
                    if gap > active_rule.burst_window_ms as i64 {
                        continue;
                    }

                    let phash_ok = match (
                        first.phash,
                        candidates[prev_idx].phash,
                        cand.phash,
                    ) {
                        (Some(p_first), Some(p_prev), Some(p_cand)) => {
                            let d_first = hamming_distance(p_first, p_cand);
                            let d_prev = hamming_distance(p_prev, p_cand);
                            d_first <= active_rule.max_phash_distance as u32
                                && d_prev <= active_rule.max_phash_distance as u32
                        }
                        _ => false,
                    };
                    if !phash_ok {
                        continue;
                    }

                    if conflicts_with_group(cand.id, &burst, &candidates, &rejected_pairs) {
                        continue;
                    }

                    burst.push(cand_idx);
                    prev_idx = cand_idx;
                }

                if burst.len() >= 2 {
                    for &idx in &burst {
                        assigned.insert(candidates[idx].id);
                    }
                    planned_stacks.push((burst, "burst"));
                }
            }
        }

        // Persist each planned stack inside a deferred-FK transaction
        let mut result = AutoStackRunResult::default();
        for (group_idxs, reason) in planned_stacks {
            let primary_idx =
                select_primary_index(&group_idxs, &candidates, active_rule.primary_selection);
            let primary_id = candidates[primary_idx].id;
            let member_ids: Vec<Uuid> = group_idxs.iter().map(|&i| candidates[i].id).collect();
            let stack_id = StackId::new();

            let mut tx = self.db.begin().await?;
            sqlx::query(
                "INSERT INTO stacks (id, owner_id, primary_asset_id, auto_stacked, stack_reason)
                 VALUES ($1, $2, $3, true, $4)",
            )
            .bind(stack_id.into_inner())
            .bind(owner_uuid)
            .bind(primary_id)
            .bind(reason)
            .execute(tx.as_conn())
            .await?;

            let res = sqlx::query(
                "UPDATE assets
                    SET stack_id = $1
                  WHERE id = ANY($2) AND owner_id = $3 AND stack_id IS NULL",
            )
            .bind(stack_id.into_inner())
            .bind(&member_ids)
            .bind(owner_uuid)
            .execute(tx.as_conn())
            .await?;

            if res.rows_affected() != member_ids.len() as u64 {
                tx.rollback().await?;
                continue;
            }

            tx.commit().await?;
            result.stacks_created += 1;
            result.assets_stacked += member_ids.len();
            result.stack_ids.push(stack_id);
        }

        Ok(result)
    }
}

struct EffectiveRule {
    burst_window_ms: i32,
    max_total_span_ms: i32,
    max_phash_distance: i16,
    stack_mobile_edits: bool,
    stack_raw_jpeg: bool,
    primary_selection: PrimarySelectionStrategy,
}

impl Default for EffectiveRule {
    fn default() -> Self {
        Self {
            burst_window_ms: 3000,
            max_total_span_ms: 15000,
            max_phash_distance: 10,
            stack_mobile_edits: true,
            stack_raw_jpeg: true,
            primary_selection: PrimarySelectionStrategy::BestQuality,
        }
    }
}

impl From<&AutoStackRuleDto> for EffectiveRule {
    fn from(r: &AutoStackRuleDto) -> Self {
        Self {
            burst_window_ms: r.burst_window_ms,
            max_total_span_ms: r.max_total_span_ms,
            max_phash_distance: r.max_phash_distance,
            stack_mobile_edits: r.stack_mobile_edits,
            stack_raw_jpeg: r.stack_raw_jpeg,
            primary_selection: r.primary_selection,
        }
    }
}

struct CandidateAsset {
    id: Uuid,
    asset_type: AssetType,
    file_size: i64,
    width: Option<i32>,
    height: Option<i32>,
    is_edited: bool,
    phash: Option<i64>,
    ts: DateTime<Utc>,
    make: Option<String>,
    model: Option<String>,
    auto_stack_id: Option<String>,
    stem: String,
    ext: String,
    mobile_base_stem: String,
    is_edit_name: bool,
}

fn filter_compatible_group(
    idxs: &[usize],
    candidates: &[CandidateAsset],
    assigned: &HashSet<Uuid>,
    rejected_pairs: &HashSet<(Uuid, Uuid)>,
) -> Vec<usize> {
    let mut group = Vec::new();
    for &idx in idxs {
        let id = candidates[idx].id;
        if assigned.contains(&id) {
            continue;
        }
        if !conflicts_with_group(id, &group, candidates, rejected_pairs) {
            group.push(idx);
        }
    }
    group
}

fn conflicts_with_group(
    cand_id: Uuid,
    group: &[usize],
    candidates: &[CandidateAsset],
    rejected_pairs: &HashSet<(Uuid, Uuid)>,
) -> bool {
    group
        .iter()
        .any(|&g_idx| is_pair_rejected(cand_id, candidates[g_idx].id, rejected_pairs))
}

fn is_pair_rejected(a: Uuid, b: Uuid, rejected_pairs: &HashSet<(Uuid, Uuid)>) -> bool {
    let key = if a < b { (a, b) } else { (b, a) };
    rejected_pairs.contains(&key)
}

fn hamming_distance(a: i64, b: i64) -> u32 {
    ((a as u64) ^ (b as u64)).count_ones()
}

fn select_primary_index(
    group: &[usize],
    candidates: &[CandidateAsset],
    strategy: PrimarySelectionStrategy,
) -> usize {
    *group
        .iter()
        .min_by(|&&a_idx, &&b_idx| {
            let a = &candidates[a_idx];
            let b = &candidates[b_idx];
            match strategy {
                PrimarySelectionStrategy::BestQuality => {
                    let a_display = !is_raw_ext(&a.ext);
                    let b_display = !is_raw_ext(&b.ext);
                    let a_px = pixels(a);
                    let b_px = pixels(b);
                    b_px.cmp(&a_px)
                        .then_with(|| b_display.cmp(&a_display))
                        .then_with(|| b.file_size.cmp(&a.file_size))
                        .then_with(|| a.ts.cmp(&b.ts))
                        .then_with(|| a.id.cmp(&b.id))
                }
                PrimarySelectionStrategy::EditedFirst => b
                    .is_edited
                    .cmp(&a.is_edited)
                    .then_with(|| pixels(b).cmp(&pixels(a)))
                    .then_with(|| b.file_size.cmp(&a.file_size))
                    .then_with(|| a.ts.cmp(&b.ts))
                    .then_with(|| a.id.cmp(&b.id)),
                PrimarySelectionStrategy::RawFirst => is_raw_ext(&b.ext)
                    .cmp(&is_raw_ext(&a.ext))
                    .then_with(|| pixels(b).cmp(&pixels(a)))
                    .then_with(|| b.file_size.cmp(&a.file_size))
                    .then_with(|| a.ts.cmp(&b.ts))
                    .then_with(|| a.id.cmp(&b.id)),
                PrimarySelectionStrategy::Earliest => {
                    a.ts.cmp(&b.ts).then_with(|| a.id.cmp(&b.id))
                }
            }
        })
        .expect("group has >= 2 members")
}

fn pixels(c: &CandidateAsset) -> i64 {
    match (c.width, c.height) {
        (Some(w), Some(h)) if w > 0 && h > 0 => (w as i64) * (h as i64),
        _ => 0,
    }
}

fn split_stem_ext(filename: &str) -> (String, String) {
    let lower = filename.to_ascii_lowercase();
    match lower.rfind('.') {
        Some(dot) if dot > 0 => (lower[..dot].to_string(), lower[(dot + 1)..].to_string()),
        _ => (lower, String::new()),
    }
}

fn normalize_mobile_edit_stem(stem: &str) -> (String, bool) {
    // Apple iOS edited files: IMG_1234 -> IMG_E1234
    if let Some(rest) = stem.strip_prefix("img_e")
        && !rest.is_empty()
        && rest.chars().all(|c| c.is_ascii_digit())
    {
        return (format!("img_{rest}"), true);
    }
    // Google Pixel / Android / common edit suffixes
    for suffix in [".edit", "_edit", "-edit", "_edited", "-edited", " (edited)"] {
        if let Some(base) = stem.strip_suffix(suffix)
            && !base.is_empty()
        {
            return (base.to_string(), true);
        }
    }
    if let Some(pos) = stem.rfind('~') {
        let suffix = &stem[(pos + 1)..];
        if !suffix.is_empty() && suffix.chars().all(|c| c.is_ascii_digit()) && pos > 0 {
            return (stem[..pos].to_string(), true);
        }
    }
    (stem.to_string(), false)
}

fn is_raw_ext(ext: &str) -> bool {
    matches!(
        ext,
        "dng" | "cr2" | "cr3" | "nef" | "arw" | "orf" | "rw2" | "raf" | "pef" | "srw" | "raw"
    )
}

fn is_jpeg_or_heif_ext(ext: &str) -> bool {
    matches!(ext, "jpg" | "jpeg" | "heic" | "heif" | "hif")
}

fn validate_rule(req: &UpsertAutoStackRuleDto) -> ApiResult<()> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("rule name cannot be empty".into()));
    }
    if !(100..=30_000).contains(&req.burst_window_ms) {
        return Err(ApiError::BadRequest(
            "burstWindowMs must be between 100 and 30000".into(),
        ));
    }
    if !(1000..=120_000).contains(&req.max_total_span_ms) {
        return Err(ApiError::BadRequest(
            "maxTotalSpanMs must be between 1000 and 120000".into(),
        ));
    }
    if !(0..=32).contains(&req.max_phash_distance) {
        return Err(ApiError::BadRequest(
            "maxPhashDistance must be between 0 and 32".into(),
        ));
    }
    if !(0.5..=1.0).contains(&req.min_clip_similarity) {
        return Err(ApiError::BadRequest(
            "minClipSimilarity must be between 0.5 and 1.0".into(),
        ));
    }
    Ok(())
}

fn row_to_rule_dto(r: &sqlx::postgres::PgRow) -> AutoStackRuleDto {
    let sel_str: String = r.get("primary_selection");
    AutoStackRuleDto {
        id: r.get("id"),
        owner_id: UserId::from_uuid(r.get("owner_id")),
        name: r.get("name"),
        enabled: r.get("enabled"),
        burst_window_ms: r.get("burst_window_ms"),
        max_total_span_ms: r.get("max_total_span_ms"),
        max_phash_distance: r.get("max_phash_distance"),
        min_clip_similarity: r.get("min_clip_similarity"),
        stack_mobile_edits: r.get("stack_mobile_edits"),
        stack_raw_jpeg: r.get("stack_raw_jpeg"),
        primary_selection: PrimarySelectionStrategy::from_str_opt(&sel_str)
            .unwrap_or(PrimarySelectionStrategy::BestQuality),
        created_at: r.get("created_at"),
        updated_at: r.get("updated_at"),
    }
}
