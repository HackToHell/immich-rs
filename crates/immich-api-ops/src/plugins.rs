use crate::dtos::{
    PluginApiDto, PluginListQuery, PluginMethodApiDto, PluginMethodsQuery, PluginTemplateApiDto,
    RegisterPluginApiInput,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AdminUser, AppState, AuthUser, HttpResult};
use immich_core::{Permission, PluginId};
use immich_workflow::ExtismPluginRuntime;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

fn build_runtime(state: &AppState) -> ExtismPluginRuntime {
    ExtismPluginRuntime::new(state.db.clone(), state.config.app.timeouts.clone())
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_plugins, register_plugin))
        .routes(routes!(list_plugin_methods))
        .routes(routes!(list_plugin_templates))
        .routes(routes!(get_plugin, delete_plugin))
}

#[utoipa::path(
    get,
    path = "/plugins",
    tag = "Plugins",
    params(PluginListQuery),
    responses((status = 200, body = Vec<PluginApiDto>))
)]
pub async fn list_plugins(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<PluginListQuery>,
) -> HttpResult<Json<Vec<PluginApiDto>>> {
    require_permission(&principal, Permission::PluginRead)?;
    let runtime = build_runtime(&state);
    let plugins = runtime.list_plugins().await?;
    let filtered = plugins
        .into_iter()
        .filter(|p| query.id.is_none_or(|id| p.id == id))
        .filter(|p| query.enabled.is_none_or(|en| p.enabled == en))
        .filter(|p| query.name.as_deref().is_none_or(|n| p.name.contains(n)))
        .filter(|p| query.title.as_deref().is_none_or(|t| p.title.contains(t)))
        .filter(|p| {
            query
                .description
                .as_deref()
                .is_none_or(|d| p.description.contains(d))
        })
        .filter(|p| query.version.as_deref().is_none_or(|v| p.version == v))
        .map(Into::into)
        .collect();
    Ok(Json(filtered))
}

#[utoipa::path(
    post,
    path = "/plugins",
    tag = "Plugins",
    request_body = RegisterPluginApiInput,
    responses((status = 201, body = PluginApiDto))
)]
pub async fn register_plugin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<RegisterPluginApiInput>,
) -> HttpResult<(StatusCode, Json<PluginApiDto>)> {
    require_permission(&principal, Permission::PluginCreate)?;
    let runtime = build_runtime(&state);
    let created = runtime.register_plugin(body.into()).await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

#[utoipa::path(
    get,
    path = "/plugins/methods",
    tag = "Plugins",
    params(PluginMethodsQuery),
    responses((status = 200, body = Vec<PluginMethodApiDto>))
)]
pub async fn list_plugin_methods(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<PluginMethodsQuery>,
) -> HttpResult<Json<Vec<PluginMethodApiDto>>> {
    require_permission(&principal, Permission::PluginRead)?;
    let runtime = build_runtime(&state);
    let methods = runtime.list_methods(query.plugin_id).await?;
    let filtered = methods
        .into_iter()
        .filter(|m| query.id.is_none_or(|id| m.id == id))
        .filter(|m| query.name.as_deref().is_none_or(|n| m.name.contains(n)))
        .filter(|m| query.title.as_deref().is_none_or(|t| m.title.contains(t)))
        .filter(|m| {
            query
                .description
                .as_deref()
                .is_none_or(|d| m.description.contains(d))
        })
        .filter(|m| {
            query
                .method_type
                .as_deref()
                .is_none_or(|ty| m.types.iter().any(|t| t == ty))
        })
        .map(Into::into)
        .collect();
    Ok(Json(filtered))
}

#[utoipa::path(
    get,
    path = "/plugins/templates",
    tag = "Plugins",
    responses((status = 200, body = Vec<PluginTemplateApiDto>))
)]
pub async fn list_plugin_templates(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<PluginTemplateApiDto>>> {
    require_permission(&principal, Permission::PluginRead)?;
    let runtime = build_runtime(&state);
    let templates = runtime
        .list_templates()
        .await?
        .into_iter()
        .map(Into::into)
        .collect();
    Ok(Json(templates))
}

#[utoipa::path(
    get,
    path = "/plugins/{id}",
    tag = "Plugins",
    params(("id" = PluginId, Path, description = "Plugin ID")),
    responses((status = 200, body = PluginApiDto))
)]
pub async fn get_plugin(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<PluginId>,
) -> HttpResult<Json<PluginApiDto>> {
    require_permission(&principal, Permission::PluginRead)?;
    let runtime = build_runtime(&state);
    let plugin = runtime.get_plugin(id).await?;
    Ok(Json(plugin.into()))
}

#[utoipa::path(
    delete,
    path = "/plugins/{id}",
    tag = "Plugins",
    params(("id" = PluginId, Path, description = "Plugin ID")),
    responses((status = 204))
)]
pub async fn delete_plugin(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<PluginId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::PluginDelete)?;
    let runtime = build_runtime(&state);
    runtime.delete_plugin(id).await?;
    Ok(StatusCode::NO_CONTENT)
}
