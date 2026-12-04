use crate::dtos::{
    WorkflowApiDto, WorkflowCreateApiDto, WorkflowListQuery, WorkflowLogApiDto, WorkflowLogsQuery,
    WorkflowShareExportApiDto, WorkflowTriggerApiDto, WorkflowUpdateApiDto,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_core::{Permission, WorkflowId};
use immich_workflow::{ExtismPluginRuntime, NotificationService, WorkflowEngine};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

fn build_engine(state: &AppState) -> WorkflowEngine {
    let notifications = NotificationService::with_realtime(state.db.clone(), state.realtime.clone());
    let plugins = ExtismPluginRuntime::new(state.db.clone(), state.config.app.timeouts.clone());
    WorkflowEngine::new(
        state.db.clone(),
        state.access.clone(),
        state.jobs.clone(),
        notifications,
        plugins,
        state.clock.clone(),
        state.config.app.timeouts.clone(),
    )
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_workflows, create_workflow))
        .routes(routes!(list_workflow_triggers))
        .routes(routes!(get_workflow, update_workflow, delete_workflow))
        .routes(routes!(get_workflow_logs))
        .routes(routes!(get_workflow_share))
}

#[utoipa::path(
    get,
    path = "/workflows",
    tag = "Workflows",
    params(WorkflowListQuery),
    responses((status = 200, body = Vec<WorkflowApiDto>))
)]
pub async fn list_workflows(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<WorkflowListQuery>,
) -> HttpResult<Json<Vec<WorkflowApiDto>>> {
    require_permission(&principal, Permission::WorkflowRead)?;
    let engine = build_engine(&state);
    let items = engine.list(principal.user_id).await?;
    let filtered = items
        .into_iter()
        .filter(|w| query.id.is_none_or(|id| w.id == id))
        .filter(|w| query.enabled.is_none_or(|en| w.enabled == en))
        .filter(|w| query.logging.is_none_or(|lg| w.logging == lg))
        .filter(|w| {
            query
                .trigger
                .as_deref()
                .is_none_or(|t| w.trigger.eq_ignore_ascii_case(t))
        })
        .filter(|w| {
            query
                .name
                .as_deref()
                .is_none_or(|n| w.name.as_deref().is_some_and(|wn| wn.contains(n)))
        })
        .filter(|w| {
            query
                .description
                .as_deref()
                .is_none_or(|d| w.description.as_deref().is_some_and(|wd| wd.contains(d)))
        })
        .map(Into::into)
        .collect();
    Ok(Json(filtered))
}

#[utoipa::path(
    post,
    path = "/workflows",
    tag = "Workflows",
    request_body = WorkflowCreateApiDto,
    responses((status = 201, body = WorkflowApiDto))
)]
pub async fn create_workflow(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<WorkflowCreateApiDto>,
) -> HttpResult<(StatusCode, Json<WorkflowApiDto>)> {
    require_permission(&principal, Permission::WorkflowCreate)?;
    let engine = build_engine(&state);
    let created = engine.create(principal.user_id, body.into()).await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    get,
    path = "/workflows/triggers",
    tag = "Workflows",
    responses((status = 200, body = Vec<WorkflowTriggerApiDto>))
)]
pub async fn list_workflow_triggers(
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<WorkflowTriggerApiDto>>> {
    let engine = build_engine(&state);
    let triggers = engine
        .list_triggers()
        .into_iter()
        .map(Into::into)
        .collect();
    Ok(Json(triggers))
}

#[utoipa::path(
    get,
    path = "/workflows/{id}",
    tag = "Workflows",
    params(("id" = WorkflowId, Path, description = "Workflow ID")),
    responses((status = 200, body = WorkflowApiDto))
)]
pub async fn get_workflow(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<WorkflowId>,
) -> HttpResult<Json<WorkflowApiDto>> {
    require_permission(&principal, Permission::WorkflowRead)?;
    let engine = build_engine(&state);
    let wf = engine.get(principal.user_id, id).await?;
    Ok(Json(wf.into()))
}

#[utoipa::path(
    put,
    path = "/workflows/{id}",
    tag = "Workflows",
    params(("id" = WorkflowId, Path, description = "Workflow ID")),
    request_body = WorkflowUpdateApiDto,
    responses((status = 200, body = WorkflowApiDto))
)]
pub async fn update_workflow(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<WorkflowId>,
    Json(body): Json<WorkflowUpdateApiDto>,
) -> HttpResult<Json<WorkflowApiDto>> {
    require_permission(&principal, Permission::WorkflowUpdate)?;
    let engine = build_engine(&state);
    let wf = engine.update(principal.user_id, id, body.into()).await?;
    Ok(Json(wf.into()))
}

#[utoipa::path(
    delete,
    path = "/workflows/{id}",
    tag = "Workflows",
    params(("id" = WorkflowId, Path, description = "Workflow ID")),
    responses((status = 204))
)]
pub async fn delete_workflow(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<WorkflowId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::WorkflowDelete)?;
    let engine = build_engine(&state);
    engine.delete(principal.user_id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/workflows/{id}/logs",
    tag = "Workflows",
    params(
        ("id" = WorkflowId, Path, description = "Workflow ID"),
        WorkflowLogsQuery
    ),
    responses((status = 200, body = Vec<WorkflowLogApiDto>))
)]
pub async fn get_workflow_logs(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<WorkflowId>,
    Query(query): Query<WorkflowLogsQuery>,
) -> HttpResult<Json<Vec<WorkflowLogApiDto>>> {
    require_permission(&principal, Permission::WorkflowLogs)?;
    let engine = build_engine(&state);
    let limit = query.limit.unwrap_or(200).clamp(1, 1000);
    let logs = engine.get_logs(principal.user_id, id, limit).await?;
    let filtered = logs
        .into_iter()
        .filter(|l| query.result.is_none_or(|r| l.result == r))
        .filter(|l| query.before.is_none_or(|b| l.created_at < b))
        .map(Into::into)
        .collect();
    Ok(Json(filtered))
}

#[utoipa::path(
    get,
    path = "/workflows/{id}/share",
    tag = "Workflows",
    params(("id" = WorkflowId, Path, description = "Workflow ID")),
    responses((status = 200, body = WorkflowShareExportApiDto))
)]
pub async fn get_workflow_share(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<WorkflowId>,
) -> HttpResult<Json<WorkflowShareExportApiDto>> {
    require_permission(&principal, Permission::WorkflowRead)?;
    let engine = build_engine(&state);
    let exported = engine.get_share_export(principal.user_id, id).await?;
    Ok(Json(exported.into()))
}
