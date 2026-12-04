use crate::access::{auto_stack_engine, stack_service};
use crate::dtos::{
    AutoStackRuleResponseDto, AutoStackRunResponseDto, BulkStackIdsDto, SearchStacksQuery,
    StackCreateDto, StackResponseBodyDto, StackUpdateDto, UpsertAutoStackRuleRequestDto,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{AssetId, Permission, StackId};
use uuid::Uuid;

#[utoipa::path(
    get,
    path = "/stacks",
    operation_id = "searchStacks",
    tag = "Stacks",
    params(SearchStacksQuery),
    responses((status = 200, description = "Stacks list", body = Vec<StackResponseBodyDto>))
)]
pub async fn search_stacks(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<SearchStacksQuery>,
) -> HttpResult<Json<Vec<StackResponseBodyDto>>> {
    let stacks = stack_service(&state)
        .search_stacks(&principal, query.primary_asset_id)
        .await?;
    Ok(Json(stacks.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/stacks",
    operation_id = "createStack",
    tag = "Stacks",
    request_body = StackCreateDto,
    responses((status = 201, description = "Created stack", body = StackResponseBodyDto))
)]
pub async fn create_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<StackCreateDto>,
) -> HttpResult<(StatusCode, Json<StackResponseBodyDto>)> {
    let stack = stack_service(&state)
        .create_stack(&principal, body.asset_ids)
        .await?;
    Ok((StatusCode::CREATED, Json(stack.into())))
}

#[utoipa::path(
    get,
    path = "/stacks/{id}",
    operation_id = "getStack",
    tag = "Stacks",
    params(("id" = Uuid, Path, description = "Stack ID")),
    responses((status = 200, description = "Stack details", body = StackResponseBodyDto))
)]
pub async fn get_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<StackId>,
) -> HttpResult<Json<StackResponseBodyDto>> {
    let stack = stack_service(&state).get_stack(&principal, id).await?;
    Ok(Json(stack.into()))
}

#[utoipa::path(
    put,
    path = "/stacks/{id}",
    operation_id = "updateStack",
    tag = "Stacks",
    params(("id" = Uuid, Path, description = "Stack ID")),
    request_body = StackUpdateDto,
    responses((status = 200, description = "Updated stack", body = StackResponseBodyDto))
)]
pub async fn update_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<StackId>,
    Json(body): Json<StackUpdateDto>,
) -> HttpResult<Json<StackResponseBodyDto>> {
    let stack = stack_service(&state)
        .update_stack(&principal, id, body.primary_asset_id)
        .await?;
    Ok(Json(stack.into()))
}

#[utoipa::path(
    delete,
    path = "/stacks",
    operation_id = "deleteStacks",
    tag = "Stacks",
    request_body = BulkStackIdsDto,
    responses((status = 204, description = "Stacks deleted"))
)]
pub async fn delete_stacks(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<BulkStackIdsDto>,
) -> HttpResult<StatusCode> {
    stack_service(&state)
        .delete_stacks(&principal, &body.ids)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/stacks/{id}",
    operation_id = "deleteStack",
    tag = "Stacks",
    params(("id" = Uuid, Path, description = "Stack ID")),
    responses((status = 204, description = "Stack deleted"))
)]
pub async fn delete_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<StackId>,
) -> HttpResult<StatusCode> {
    stack_service(&state).delete_stack(&principal, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/stacks/{id}/assets/{assetId}",
    operation_id = "removeAssetFromStack",
    tag = "Stacks",
    params(
        ("id" = Uuid, Path, description = "Stack ID"),
        ("assetId" = Uuid, Path, description = "Asset ID")
    ),
    responses((status = 204, description = "Asset removed from stack"))
)]
pub async fn remove_asset_from_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path((id, asset_id)): Path<(StackId, AssetId)>,
) -> HttpResult<StatusCode> {
    stack_service(&state)
        .remove_asset_from_stack(&principal, id, asset_id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/stacks/auto-rules",
    operation_id = "listAutoStackRules",
    tag = "Stacks",
    responses((status = 200, description = "Auto-stack rules", body = Vec<AutoStackRuleResponseDto>))
)]
pub async fn list_auto_stack_rules(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<AutoStackRuleResponseDto>>> {
    let rules = auto_stack_engine(&state).list_rules(&principal).await?;
    Ok(Json(rules.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    put,
    path = "/stacks/auto-rules",
    operation_id = "upsertAutoStackRule",
    tag = "Stacks",
    request_body = UpsertAutoStackRuleRequestDto,
    responses((status = 200, description = "Upserted auto-stack rule", body = AutoStackRuleResponseDto))
)]
pub async fn upsert_auto_stack_rule(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<UpsertAutoStackRuleRequestDto>,
) -> HttpResult<Json<AutoStackRuleResponseDto>> {
    let rule = auto_stack_engine(&state)
        .upsert_rule(&principal, body.into())
        .await?;
    Ok(Json(rule.into()))
}

#[utoipa::path(
    delete,
    path = "/stacks/auto-rules/{id}",
    operation_id = "deleteAutoStackRule",
    tag = "Stacks",
    params(("id" = Uuid, Path, description = "Auto-stack rule ID")),
    responses((status = 204, description = "Auto-stack rule deleted"))
)]
pub async fn delete_auto_stack_rule(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    auto_stack_engine(&state)
        .delete_rule(&principal, id)
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/stacks/auto-run",
    operation_id = "runAutoStack",
    tag = "Stacks",
    responses((status = 200, description = "Auto-stack execution result", body = AutoStackRunResponseDto))
)]
pub async fn run_auto_stack(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<AutoStackRunResponseDto>> {
    require_permission(&principal, Permission::StackCreate)?;
    let res = auto_stack_engine(&state)
        .run_auto_stack(principal.user_id)
        .await?;
    Ok(Json(res.into()))
}
