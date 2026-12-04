use crate::dtos::{
    AddUserGroupMembersDto, CreateGrantDto, CreateUserGroupDto, ListGrantsQuery,
    TransferGroupOwnershipDto, UpdateGrantDto, UpdateUserGroupDto, UserGroupDetailResponseDto,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{
    ApiError, GrantId, GrantResponseDto, Permission, ResourceKind, UserGroupId,
    UserGroupMemberDto, UserGroupResponseDto, UserGroupRole, UserId,
};
use immich_sharing::{
    CreateGrantRequest, CreateUserGroupRequest, GrantService, UpdateGrantRequest,
    UpdateUserGroupRequest, UserGroupService,
};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_user_groups, create_user_group))
        .routes(routes!(
            get_user_group,
            update_user_group,
            delete_user_group
        ))
        .routes(routes!(add_user_group_members))
        .routes(routes!(remove_user_group_member))
        .routes(routes!(transfer_user_group_ownership))
        .routes(routes!(list_grants, create_grant))
        .routes(routes!(update_grant, delete_grant))
}

#[utoipa::path(
    get,
    path = "/user-groups",
    tag = "User groups",
    operation_id = "listUserGroups",
    responses(
        (status = 200, description = "User groups owned by or containing caller", body = [UserGroupResponseDto])
    )
)]
pub async fn list_user_groups(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<UserGroupResponseDto>>> {
    require_permission(&principal, Permission::UserGroupRead)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let groups = svc.list_my_groups(&principal).await?;
    Ok(Json(groups))
}

#[utoipa::path(
    post,
    path = "/user-groups",
    tag = "User groups",
    operation_id = "createUserGroup",
    request_body = CreateUserGroupDto,
    responses(
        (status = 201, description = "User group created", body = UserGroupResponseDto)
    )
)]
pub async fn create_user_group(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<CreateUserGroupDto>,
) -> HttpResult<(StatusCode, Json<UserGroupResponseDto>)> {
    require_permission(&principal, Permission::UserGroupCreate)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let created = svc
        .create_group(
            &principal,
            CreateUserGroupRequest {
                name: req.name,
                description: req.description,
                avatar_color: req.avatar_color,
                member_ids: req.member_ids,
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[utoipa::path(
    get,
    path = "/user-groups/{id}",
    tag = "User groups",
    operation_id = "getUserGroup",
    params(
        ("id" = Uuid, Path, description = "User Group ID")
    ),
    responses(
        (status = 200, description = "User group details and members", body = UserGroupDetailResponseDto),
        (status = 403, description = "Not a member or owner"),
        (status = 404, description = "Group not found")
    )
)]
pub async fn get_user_group(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserGroupId>,
) -> HttpResult<Json<UserGroupDetailResponseDto>> {
    require_permission(&principal, Permission::UserGroupRead)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let detail = svc.get_group(&principal, id).await?;
    Ok(Json(UserGroupDetailResponseDto {
        group: detail.group,
        members: detail.members,
    }))
}

#[utoipa::path(
    put,
    path = "/user-groups/{id}",
    tag = "User groups",
    operation_id = "updateUserGroup",
    params(
        ("id" = Uuid, Path, description = "User Group ID")
    ),
    request_body = UpdateUserGroupDto,
    responses(
        (status = 200, description = "User group updated", body = UserGroupResponseDto),
        (status = 403, description = "Only group owner can modify group")
    )
)]
pub async fn update_user_group(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserGroupId>,
    Json(req): Json<UpdateUserGroupDto>,
) -> HttpResult<Json<UserGroupResponseDto>> {
    require_permission(&principal, Permission::UserGroupUpdate)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let updated = svc
        .update_group(
            &principal,
            id,
            UpdateUserGroupRequest {
                name: req.name,
                description: req.description,
                avatar_color: req.avatar_color,
            },
        )
        .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/user-groups/{id}",
    tag = "User groups",
    operation_id = "deleteUserGroup",
    params(
        ("id" = Uuid, Path, description = "User Group ID")
    ),
    responses(
        (status = 204, description = "User group deleted"),
        (status = 403, description = "Only group owner can delete group")
    )
)]
pub async fn delete_user_group(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserGroupId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::UserGroupDelete)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    svc.delete_group(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/user-groups/{id}/members",
    tag = "User groups",
    operation_id = "addUserGroupMembers",
    params(
        ("id" = Uuid, Path, description = "User Group ID")
    ),
    request_body = AddUserGroupMembersDto,
    responses(
        (status = 200, description = "Updated group membership list", body = [UserGroupMemberDto]),
        (status = 403, description = "Only group owner can mutate membership")
    )
)]
pub async fn add_user_group_members(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserGroupId>,
    Json(req): Json<AddUserGroupMembersDto>,
) -> HttpResult<Json<Vec<UserGroupMemberDto>>> {
    require_permission(&principal, Permission::UserGroupUpdate)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let members = svc
        .add_members(
            &principal,
            id,
            &req.user_ids,
            req.role.unwrap_or(UserGroupRole::Member),
        )
        .await?;
    Ok(Json(members))
}

#[utoipa::path(
    delete,
    path = "/user-groups/{id}/members/{userId}",
    tag = "User groups",
    operation_id = "removeUserGroupMember",
    params(
        ("id" = Uuid, Path, description = "User Group ID"),
        ("userId" = Uuid, Path, description = "User ID")
    ),
    responses(
        (status = 204, description = "Member removed from user group"),
        (status = 403, description = "Only group owner can mutate membership")
    )
)]
pub async fn remove_user_group_member(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, user_id)): Path<(UserGroupId, UserId)>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::UserGroupUpdate)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    svc.remove_member(&principal, id, user_id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/user-groups/{id}/transfer-ownership",
    tag = "User groups",
    operation_id = "transferUserGroupOwnership",
    params(
        ("id" = Uuid, Path, description = "User Group ID")
    ),
    request_body = TransferGroupOwnershipDto,
    responses(
        (status = 200, description = "Ownership transferred", body = UserGroupResponseDto),
        (status = 403, description = "Only group owner can transfer ownership")
    )
)]
pub async fn transfer_user_group_ownership(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<UserGroupId>,
    Json(req): Json<TransferGroupOwnershipDto>,
) -> HttpResult<Json<UserGroupResponseDto>> {
    require_permission(&principal, Permission::UserGroupUpdate)?;
    let svc = UserGroupService::with_clock(state.db.clone(), state.clock.clone());
    let updated = svc
        .transfer_ownership(&principal, id, req.new_owner_id)
        .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    get,
    path = "/sharing/grants",
    tag = "Sharing grants",
    operation_id = "listGrants",
    params(
        ("resourceType" = Option<ResourceKind>, Query, description = "Filter by resource type"),
        ("resourceId" = Option<Uuid>, Query, description = "Filter by resource ID"),
        ("userId" = Option<Uuid>, Query, description = "Target grantee user ID")
    ),
    responses(
        (status = 200, description = "Matching resource grants", body = [GrantResponseDto])
    )
)]
pub async fn list_grants(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<ListGrantsQuery>,
) -> HttpResult<Json<Vec<GrantResponseDto>>> {
    require_permission(&principal, Permission::GrantRead)?;
    let svc = GrantService::with_clock(state.db.clone(), state.clock.clone());

    let grants = match (query.resource_type, query.resource_id) {
        (Some(rtype), Some(rid)) => svc.list_grants_for_resource(&principal, rtype, rid).await?,
        (None, None) => {
            let target_user = query.user_id.unwrap_or(principal.user_id);
            svc.list_grants_for_user(&principal, target_user).await?
        }
        _ => {
            return Err(ApiError::BadRequest(
                "resourceType and resourceId must both be provided together".into(),
            )
            .into());
        }
    };

    Ok(Json(grants))
}

#[utoipa::path(
    post,
    path = "/sharing/grants",
    tag = "Sharing grants",
    operation_id = "createGrant",
    request_body = CreateGrantDto,
    responses(
        (status = 201, description = "Resource grant created", body = GrantResponseDto)
    )
)]
pub async fn create_grant(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(req): Json<CreateGrantDto>,
) -> HttpResult<(StatusCode, Json<GrantResponseDto>)> {
    require_permission(&principal, Permission::GrantCreate)?;
    let svc = GrantService::with_clock(state.db.clone(), state.clock.clone());
    let created = svc
        .create_grant(
            &principal,
            CreateGrantRequest {
                resource_type: req.resource_type,
                resource_id: req.resource_id,
                grantee_user_id: req.grantee_user_id,
                grantee_group_id: req.grantee_group_id,
                role: req.role,
                can_download: req.can_download,
                can_upload: req.can_upload,
                can_comment: req.can_comment,
                can_see_exif: req.can_see_exif,
                can_see_people: req.can_see_people,
                expires_at: req.expires_at,
            },
        )
        .await?;
    Ok((StatusCode::CREATED, Json(created)))
}

#[utoipa::path(
    patch,
    path = "/sharing/grants/{id}",
    tag = "Sharing grants",
    operation_id = "updateGrant",
    params(
        ("id" = Uuid, Path, description = "Grant ID")
    ),
    request_body = UpdateGrantDto,
    responses(
        (status = 200, description = "Resource grant updated", body = GrantResponseDto)
    )
)]
pub async fn update_grant(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<GrantId>,
    Json(req): Json<UpdateGrantDto>,
) -> HttpResult<Json<GrantResponseDto>> {
    require_permission(&principal, Permission::GrantUpdate)?;
    let svc = GrantService::with_clock(state.db.clone(), state.clock.clone());
    let updated = svc
        .update_grant(
            &principal,
            id,
            UpdateGrantRequest {
                role: req.role,
                can_download: req.can_download,
                can_upload: req.can_upload,
                can_comment: req.can_comment,
                can_see_exif: req.can_see_exif,
                can_see_people: req.can_see_people,
                expires_at: req.expires_at,
            },
        )
        .await?;
    Ok(Json(updated))
}

#[utoipa::path(
    delete,
    path = "/sharing/grants/{id}",
    tag = "Sharing grants",
    operation_id = "deleteGrant",
    params(
        ("id" = Uuid, Path, description = "Grant ID")
    ),
    responses(
        (status = 204, description = "Resource grant revoked")
    )
)]
pub async fn delete_grant(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<GrantId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::GrantDelete)?;
    let svc = GrantService::with_clock(state.db.clone(), state.clock.clone());
    svc.revoke_grant(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}
