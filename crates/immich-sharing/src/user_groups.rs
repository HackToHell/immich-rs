use crate::grants::{apply_set_difference_revocations, extract_resource_from_row};
use chrono::{DateTime, Utc};
use immich_core::{
    ApiError, ApiResult, Clock, Principal, SystemClock, UserAvatarColor, UserGroupId,
    UserGroupMemberDto, UserGroupResponseDto, UserGroupRole, UserId,
};
use immich_db::{Db, Tx};
use serde::{Deserialize, Serialize};
use sqlx::Row;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateUserGroupRequest {
    pub name: String,
    #[serde(default)]
    pub description: String,
    pub avatar_color: Option<UserAvatarColor>,
    #[serde(default)]
    pub member_ids: Vec<UserId>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateUserGroupRequest {
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    pub avatar_color: Option<Option<UserAvatarColor>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UserGroupDetailDto {
    #[serde(flatten)]
    pub group: UserGroupResponseDto,
    pub members: Vec<UserGroupMemberDto>,
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(deserializer)?))
}

#[derive(Clone)]
pub struct UserGroupService {
    db: Db,
    clock: Arc<dyn Clock>,
}

impl UserGroupService {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            clock: Arc::new(SystemClock),
        }
    }

    pub fn with_clock(db: Db, clock: Arc<dyn Clock>) -> Self {
        Self { db, clock }
    }

    pub async fn create_group(
        &self,
        principal: &Principal,
        req: CreateUserGroupRequest,
    ) -> ApiResult<UserGroupResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot create user groups".into(),
            ));
        }
        let name = req.name.trim();
        if name.is_empty() {
            return Err(ApiError::BadRequest("group name cannot be empty".into()));
        }

        let mut tx = self.db.begin().await?;
        let gid = UserGroupId::new();
        let owner_id = principal.user_id.into_inner();
        let color_str = req.avatar_color.map(avatar_color_str);

        let row = sqlx::query(
            "INSERT INTO user_groups (id, name, description, avatar_color, owner_id)
             VALUES ($1, $2, $3, $4, $5)
             RETURNING id, name, description, avatar_color, owner_id, created_at, updated_at",
        )
        .bind(gid.into_inner())
        .bind(name)
        .bind(&req.description)
        .bind(color_str)
        .bind(owner_id)
        .fetch_one(tx.as_conn())
        .await?;

        if !req.member_ids.is_empty() {
            let uids: Vec<Uuid> = req
                .member_ids
                .iter()
                .map(|u| u.into_inner())
                .filter(|&u| u != owner_id)
                .collect();
            if !uids.is_empty() {
                verify_active_users(&mut tx, &uids).await?;
                sqlx::query(
                    "INSERT INTO user_group_members (group_id, user_id, role)
                     SELECT $1, u_id, 'member' FROM UNNEST($2::uuid[]) AS u_id
                     ON CONFLICT (group_id, user_id) DO NOTHING",
                )
                .bind(gid.into_inner())
                .bind(&uids)
                .execute(tx.as_conn())
                .await?;
            }
        }

        let member_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM user_group_members WHERE group_id = $1",
        )
        .bind(gid.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(group_dto_from_row(&row, member_count))
    }

    pub async fn list_my_groups(
        &self,
        principal: &Principal,
    ) -> ApiResult<Vec<UserGroupResponseDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot list user groups".into(),
            ));
        }
        let uid = principal.user_id.into_inner();
        let rows = sqlx::query(
            "SELECT ug.id, ug.name, ug.description, ug.avatar_color, ug.owner_id,
                    ug.created_at, ug.updated_at,
                    (SELECT COUNT(*) FROM user_group_members ugm WHERE ugm.group_id = ug.id) AS member_count
               FROM user_groups ug
              WHERE ug.deleted_at IS NULL
                AND (
                    ug.owner_id = $1
                    OR EXISTS (SELECT 1 FROM user_group_members ugm WHERE ugm.group_id = ug.id AND ugm.user_id = $1)
                )
              ORDER BY ug.created_at DESC",
        )
        .bind(uid)
        .fetch_all(self.db.pool())
        .await?;

        Ok(rows
            .iter()
            .map(|r| group_dto_from_row(r, r.get("member_count")))
            .collect())
    }

    pub async fn get_group(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
    ) -> ApiResult<UserGroupDetailDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot view user groups".into(),
            ));
        }
        let uid = principal.user_id.into_inner();
        let row = sqlx::query(
            "SELECT ug.id, ug.name, ug.description, ug.avatar_color, ug.owner_id,
                    ug.created_at, ug.updated_at
               FROM user_groups ug
              WHERE ug.id = $1 AND ug.deleted_at IS NULL",
        )
        .bind(group_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Err(ApiError::NotFound("user group not found".into()));
        };

        let owner_id: Uuid = row.get("owner_id");
        let is_member: bool = if owner_id == uid {
            true
        } else {
            sqlx::query_scalar(
                "SELECT EXISTS(SELECT 1 FROM user_group_members WHERE group_id = $1 AND user_id = $2)",
            )
            .bind(group_id.into_inner())
            .bind(uid)
            .fetch_one(self.db.pool())
            .await?
        };
        if !is_member {
            return Err(ApiError::Forbidden("not a member or owner of this group".into()));
        }

        let member_rows = sqlx::query(
            "SELECT user_id, role, joined_at
               FROM user_group_members
              WHERE group_id = $1
              ORDER BY joined_at ASC",
        )
        .bind(group_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let members: Vec<UserGroupMemberDto> = member_rows
            .iter()
            .map(|m| UserGroupMemberDto {
                user_id: UserId::from_uuid(m.get("user_id")),
                role: parse_group_role(m.get::<String, _>("role").as_str()),
                joined_at: m.get("joined_at"),
            })
            .collect();

        let group = group_dto_from_row(&row, members.len() as i64);
        Ok(UserGroupDetailDto { group, members })
    }

    pub async fn update_group(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
        req: UpdateUserGroupRequest,
    ) -> ApiResult<UserGroupResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot update user groups".into(),
            ));
        }
        let mut tx = self.db.begin().await?;
        let existing = require_group_owner(&mut tx, group_id, principal.user_id).await?;

        let name = match req.name {
            Some(n) => {
                let trimmed = n.trim().to_string();
                if trimmed.is_empty() {
                    return Err(ApiError::BadRequest("group name cannot be empty".into()));
                }
                trimmed
            }
            None => existing.get("name"),
        };
        let description: String = req
            .description
            .unwrap_or_else(|| existing.get("description"));
        let avatar_color: Option<String> = match req.avatar_color {
            Some(opt) => opt.map(|c| avatar_color_str(c).to_string()),
            None => existing.get("avatar_color"),
        };

        let updated = sqlx::query(
            "UPDATE user_groups
                SET name = $2, description = $3, avatar_color = $4
              WHERE id = $1
             RETURNING id, name, description, avatar_color, owner_id, created_at, updated_at",
        )
        .bind(group_id.into_inner())
        .bind(name)
        .bind(description)
        .bind(avatar_color)
        .fetch_one(tx.as_conn())
        .await?;

        let member_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM user_group_members WHERE group_id = $1",
        )
        .bind(group_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(group_dto_from_row(&updated, member_count))
    }

    pub async fn delete_group(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot delete user groups".into(),
            ));
        }
        let now = self.clock.now();
        let mut tx = self.db.begin().await?;
        let _ = require_group_owner(&mut tx, group_id, principal.user_id).await?;

        let member_ids: Vec<Uuid> = sqlx::query_scalar(
            "SELECT user_id FROM user_group_members WHERE group_id = $1",
        )
        .bind(group_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        let group_grants = sqlx::query(
            "DELETE FROM resource_grants
              WHERE grantee_group_id = $1
             RETURNING album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id, expires_at",
        )
        .bind(group_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        sqlx::query("UPDATE user_groups SET deleted_at = clock_timestamp() WHERE id = $1")
            .bind(group_id.into_inner())
            .execute(tx.as_conn())
            .await?;

        for grant in &group_grants {
            let expires_at: Option<DateTime<Utc>> = grant.get("expires_at");
            if expires_at.is_some_and(|exp| exp <= now) {
                continue;
            }
            let (rtype, rid) = extract_resource_from_row(grant);
            apply_set_difference_revocations(&mut tx, now, rtype, rid, &member_ids, false).await?;
        }

        tx.commit().await?;
        Ok(())
    }

    pub async fn transfer_ownership(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
        new_owner_id: UserId,
    ) -> ApiResult<UserGroupResponseDto> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot transfer group ownership".into(),
            ));
        }
        let mut tx = self.db.begin().await?;
        let _ = require_group_owner(&mut tx, group_id, principal.user_id).await?;
        verify_active_users(&mut tx, &[new_owner_id.into_inner()]).await?;

        let updated = sqlx::query(
            "UPDATE user_groups
                SET owner_id = $2
              WHERE id = $1
             RETURNING id, name, description, avatar_color, owner_id, created_at, updated_at",
        )
        .bind(group_id.into_inner())
        .bind(new_owner_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        let member_count: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM user_group_members WHERE group_id = $1",
        )
        .bind(group_id.into_inner())
        .fetch_one(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(group_dto_from_row(&updated, member_count))
    }

    /// Add members strictly restricted to `user_groups.owner_id` (prevents admin privilege escalation).
    pub async fn add_members(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
        user_ids: &[UserId],
        role: UserGroupRole,
    ) -> ApiResult<Vec<UserGroupMemberDto>> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot mutate group membership".into(),
            ));
        }
        let mut tx = self.db.begin().await?;
        let _ = require_group_owner(&mut tx, group_id, principal.user_id).await?;

        let raw_ids: Vec<Uuid> = user_ids.iter().map(|u| u.into_inner()).collect();
        if !raw_ids.is_empty() {
            verify_active_users(&mut tx, &raw_ids).await?;
            let role_str = group_role_str(role);
            sqlx::query(
                "INSERT INTO user_group_members (group_id, user_id, role)
                 SELECT $1, u_id, $3 FROM UNNEST($2::uuid[]) AS u_id
                 ON CONFLICT (group_id, user_id) DO UPDATE SET role = EXCLUDED.role",
            )
            .bind(group_id.into_inner())
            .bind(&raw_ids)
            .bind(role_str)
            .execute(tx.as_conn())
            .await?;
        }

        let member_rows = sqlx::query(
            "SELECT user_id, role, joined_at
               FROM user_group_members
              WHERE group_id = $1
              ORDER BY joined_at ASC",
        )
        .bind(group_id.into_inner())
        .fetch_all(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(member_rows
            .iter()
            .map(|m| UserGroupMemberDto {
                user_id: UserId::from_uuid(m.get("user_id")),
                role: parse_group_role(m.get::<String, _>("role").as_str()),
                joined_at: m.get("joined_at"),
            })
            .collect())
    }

    /// Remove a member strictly restricted to `user_groups.owner_id`, fanning out set-difference
    /// revocation tombstones across every resource granted to this group.
    pub async fn remove_member(
        &self,
        principal: &Principal,
        group_id: UserGroupId,
        user_id: UserId,
    ) -> ApiResult<()> {
        if principal.is_shared_link() {
            return Err(ApiError::Forbidden(
                "shared links cannot mutate group membership".into(),
            ));
        }
        let now = self.clock.now();
        let mut tx = self.db.begin().await?;
        let _ = require_group_owner(&mut tx, group_id, principal.user_id).await?;

        let del = sqlx::query(
            "DELETE FROM user_group_members WHERE group_id = $1 AND user_id = $2",
        )
        .bind(group_id.into_inner())
        .bind(user_id.into_inner())
        .execute(tx.as_conn())
        .await?;

        if del.rows_affected() == 0 {
            return Err(ApiError::NotFound("group member not found".into()));
        }

        // Fan out set-difference revocation tombstones across EVERY active resource granted to this group
        let active_group_grants = sqlx::query(
            "SELECT album_id, smart_album_id, memory_id, library_id, person_group_id, asset_id, partner_owner_id
               FROM resource_grants
              WHERE grantee_group_id = $1
                AND (expires_at IS NULL OR expires_at > $2)",
        )
        .bind(group_id.into_inner())
        .bind(now)
        .fetch_all(tx.as_conn())
        .await?;

        let affected = [user_id.into_inner()];
        for grant in &active_group_grants {
            let (rtype, rid) = extract_resource_from_row(grant);
            apply_set_difference_revocations(&mut tx, now, rtype, rid, &affected, false).await?;
        }

        tx.commit().await?;
        Ok(())
    }
}

async fn require_group_owner(
    tx: &mut Tx<'_>,
    group_id: UserGroupId,
    caller: UserId,
) -> ApiResult<sqlx::postgres::PgRow> {
    let row = sqlx::query(
        "SELECT id, name, description, avatar_color, owner_id, created_at, updated_at
           FROM user_groups
          WHERE id = $1 AND deleted_at IS NULL
          FOR UPDATE",
    )
    .bind(group_id.into_inner())
    .fetch_optional(tx.as_conn())
    .await?;

    let Some(row) = row else {
        return Err(ApiError::NotFound("user group not found".into()));
    };

    let owner_id: Uuid = row.get("owner_id");
    if owner_id != caller.into_inner() {
        return Err(ApiError::Forbidden(
            "only the group owner can modify or mutate membership of this user group".into(),
        ));
    }

    Ok(row)
}

async fn verify_active_users(tx: &mut Tx<'_>, user_ids: &[Uuid]) -> ApiResult<()> {
    let valid_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM users WHERE id = ANY($1) AND status = 'active' AND deleted_at IS NULL",
    )
    .bind(user_ids)
    .fetch_one(tx.as_conn())
    .await?;
    let unique: std::collections::HashSet<Uuid> = user_ids.iter().copied().collect();
    if valid_count as usize != unique.len() {
        return Err(ApiError::NotFound(
            "one or more target users not found or inactive".into(),
        ));
    }
    Ok(())
}

fn avatar_color_str(c: UserAvatarColor) -> &'static str {
    match c {
        UserAvatarColor::Primary => "primary",
        UserAvatarColor::Pink => "pink",
        UserAvatarColor::Red => "red",
        UserAvatarColor::Yellow => "yellow",
        UserAvatarColor::Blue => "blue",
        UserAvatarColor::Green => "green",
        UserAvatarColor::Purple => "purple",
        UserAvatarColor::Orange => "orange",
        UserAvatarColor::Gray => "gray",
        UserAvatarColor::Amber => "amber",
    }
}

fn parse_avatar_color(s: Option<&str>) -> Option<UserAvatarColor> {
    match s? {
        "primary" => Some(UserAvatarColor::Primary),
        "pink" => Some(UserAvatarColor::Pink),
        "red" => Some(UserAvatarColor::Red),
        "yellow" => Some(UserAvatarColor::Yellow),
        "blue" => Some(UserAvatarColor::Blue),
        "green" => Some(UserAvatarColor::Green),
        "purple" => Some(UserAvatarColor::Purple),
        "orange" => Some(UserAvatarColor::Orange),
        "gray" => Some(UserAvatarColor::Gray),
        "amber" => Some(UserAvatarColor::Amber),
        _ => None,
    }
}

fn group_role_str(r: UserGroupRole) -> &'static str {
    match r {
        UserGroupRole::Member => "member",
        UserGroupRole::Admin => "admin",
    }
}

fn parse_group_role(s: &str) -> UserGroupRole {
    match s {
        "admin" => UserGroupRole::Admin,
        _ => UserGroupRole::Member,
    }
}

fn group_dto_from_row(row: &sqlx::postgres::PgRow, member_count: i64) -> UserGroupResponseDto {
    let color: Option<String> = row.get("avatar_color");
    UserGroupResponseDto {
        id: UserGroupId::from_uuid(row.get("id")),
        name: row.get("name"),
        description: row.get("description"),
        avatar_color: parse_avatar_color(color.as_deref()),
        owner_id: UserId::from_uuid(row.get("owner_id")),
        member_count,
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}
