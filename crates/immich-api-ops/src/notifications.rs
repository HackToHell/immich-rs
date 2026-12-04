use crate::dtos::{
    EmailPreviewApiDto, NotificationApiDto, NotificationCreateApiDto, NotificationDeleteAllApiDto,
    NotificationListQuery, NotificationTemplateRenderInput, NotificationUpdateAllApiDto,
    NotificationUpdateApiDto, TemplateResponseApiDto, TestEmailRequestDto,
    TestEmailResponseApiDto,
};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AdminUser, AppState, AuthUser, HttpResult};
use immich_core::{NotificationId, Permission};
use immich_workflow::{
    preview_email_template, render_email_template, CreateNotificationInput, EmailDispatcher,
    EmailTemplateKind, ListNotificationsFilter, NotificationService, UpdateNotificationInput,
};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

fn build_service(state: &AppState) -> NotificationService {
    NotificationService::with_realtime(state.db.clone(), state.realtime.clone())
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(
            list_notifications,
            bulk_update_notifications,
            bulk_delete_notifications
        ))
        .routes(routes!(
            get_notification,
            update_notification,
            delete_notification
        ))
        .routes(routes!(admin_create_notification))
        .routes(routes!(admin_render_template))
        .routes(routes!(admin_preview_template))
        .routes(routes!(admin_test_email))
}

#[utoipa::path(
    get,
    path = "/notifications",
    tag = "Notifications",
    params(NotificationListQuery),
    responses((status = 200, body = Vec<NotificationApiDto>))
)]
pub async fn list_notifications(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<NotificationListQuery>,
) -> HttpResult<Json<Vec<NotificationApiDto>>> {
    require_permission(&principal, Permission::NotificationRead)?;
    let svc = build_service(&state);
    if let Some(id) = query.id {
        let item = svc.get(principal.user_id, id).await?;
        return Ok(Json(vec![item.into()]));
    }
    let items = svc
        .list(
            principal.user_id,
            ListNotificationsFilter {
                unread_only: query.unread.unwrap_or(false),
                include_global: query.include_global.unwrap_or(false),
                level: query.level,
                notification_type: query.notification_type,
                limit: query.limit,
            },
        )
        .await?;
    Ok(Json(items.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    put,
    path = "/notifications",
    tag = "Notifications",
    request_body = NotificationUpdateAllApiDto,
    responses((status = 204))
)]
pub async fn bulk_update_notifications(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<NotificationUpdateAllApiDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::NotificationUpdate)?;
    let read = match (body.is_read, body.read_at) {
        (Some(flag), _) => flag,
        (None, Some(Some(_))) => true,
        (None, Some(None)) => false,
        (None, None) => true,
    };
    let svc = build_service(&state);
    svc.bulk_update(principal.user_id, &body.ids, read).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    delete,
    path = "/notifications",
    tag = "Notifications",
    request_body = NotificationDeleteAllApiDto,
    responses((status = 204))
)]
pub async fn bulk_delete_notifications(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Json(body): Json<NotificationDeleteAllApiDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::NotificationDelete)?;
    let svc = build_service(&state);
    svc.bulk_delete(principal.user_id, &body.ids).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/notifications/{id}",
    tag = "Notifications",
    params(("id" = NotificationId, Path, description = "Notification ID")),
    responses((status = 200, body = NotificationApiDto))
)]
pub async fn get_notification(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<NotificationId>,
) -> HttpResult<Json<NotificationApiDto>> {
    require_permission(&principal, Permission::NotificationRead)?;
    let svc = build_service(&state);
    let item = svc.get(principal.user_id, id).await?;
    Ok(Json(item.into()))
}

#[utoipa::path(
    put,
    path = "/notifications/{id}",
    tag = "Notifications",
    params(("id" = NotificationId, Path, description = "Notification ID")),
    request_body = NotificationUpdateApiDto,
    responses((status = 200, body = NotificationApiDto))
)]
pub async fn update_notification(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<NotificationId>,
    Json(body): Json<NotificationUpdateApiDto>,
) -> HttpResult<Json<NotificationApiDto>> {
    require_permission(&principal, Permission::NotificationUpdate)?;
    let is_read = match (body.is_read, body.read_at) {
        (Some(flag), _) => Some(flag),
        (None, Some(Some(_))) => Some(true),
        (None, Some(None)) => Some(false),
        (None, None) => None,
    };
    let svc = build_service(&state);
    let updated = svc
        .update(principal.user_id, id, UpdateNotificationInput { is_read })
        .await?;
    Ok(Json(updated.into()))
}

#[utoipa::path(
    delete,
    path = "/notifications/{id}",
    tag = "Notifications",
    params(("id" = NotificationId, Path, description = "Notification ID")),
    responses((status = 204))
)]
pub async fn delete_notification(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Path(id): Path<NotificationId>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::NotificationDelete)?;
    let svc = build_service(&state);
    svc.delete(principal.user_id, id).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/admin/notifications",
    tag = "Notifications (admin)",
    request_body = NotificationCreateApiDto,
    responses((status = 201, body = NotificationApiDto))
)]
pub async fn admin_create_notification(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<NotificationCreateApiDto>,
) -> HttpResult<(StatusCode, Json<NotificationApiDto>)> {
    require_permission(&principal, Permission::NotificationCreate)?;
    let svc = build_service(&state);
    let created = svc
        .create(CreateNotificationInput {
            user_id: body.user_id,
            level: body.level,
            notification_type: body.notification_type,
            title: body.title,
            description: body.description,
            data: body.data,
        })
        .await?;
    Ok((StatusCode::CREATED, Json(created.into())))
}

fn build_template_kind(name: &str, input: NotificationTemplateRenderInput) -> EmailTemplateKind {
    let key = name.to_ascii_lowercase().replace(['-', '_'], "");
    match key.as_str() {
        "albuminvite" => EmailTemplateKind::AlbumInvite {
            inviter_name: input.inviter_name.unwrap_or_else(|| "Alice".into()),
            album_name: input.album_name.unwrap_or_else(|| "Shared Album".into()),
            album_url: input
                .album_url
                .unwrap_or_else(|| "https://immich.local/albums/demo".into()),
        },
        "albumupdate" => EmailTemplateKind::AlbumUpdate {
            updater_name: input.updater_name.unwrap_or_else(|| "Alice".into()),
            album_name: input.album_name.unwrap_or_else(|| "Shared Album".into()),
            asset_count: input.asset_count.unwrap_or(3),
            album_url: input
                .album_url
                .unwrap_or_else(|| "https://immich.local/albums/demo".into()),
        },
        "usersignup" => EmailTemplateKind::UserSignup {
            user_name: input.user_name.unwrap_or_else(|| "New User".into()),
            email: input.email.unwrap_or_else(|| "user@immich.local".into()),
            server_url: input
                .server_url
                .unwrap_or_else(|| "https://immich.local".into()),
            temp_password: input.temp_password,
        },
        _ => EmailTemplateKind::Custom {
            subject: input
                .subject
                .unwrap_or_else(|| format!("Immich Notification: {name}")),
            heading: input.heading.unwrap_or_else(|| name.to_string()),
            body_html: input
                .body_html
                .or(input.template)
                .unwrap_or_else(|| "<p>Notification message</p>".into()),
            body_text: input.body_text,
        },
    }
}

#[utoipa::path(
    post,
    path = "/admin/notifications/templates/{name}",
    tag = "Notifications (admin)",
    params(("name" = String, Path, description = "Template name")),
    request_body = NotificationTemplateRenderInput,
    responses((status = 200, body = TemplateResponseApiDto))
)]
pub async fn admin_render_template(
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    Json(body): Json<NotificationTemplateRenderInput>,
) -> HttpResult<Json<TemplateResponseApiDto>> {
    require_permission(&principal, Permission::NotificationCreate)?;
    let kind = build_template_kind(&name, body);
    let rendered = render_email_template(&kind);
    Ok(Json((name, rendered).into()))
}

#[utoipa::path(
    post,
    path = "/admin/notifications/templates/{name}/preview",
    tag = "Notifications (admin)",
    params(("name" = String, Path, description = "Template name")),
    request_body = NotificationTemplateRenderInput,
    responses((status = 200, body = EmailPreviewApiDto))
)]
pub async fn admin_preview_template(
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    Json(body): Json<NotificationTemplateRenderInput>,
) -> HttpResult<Json<EmailPreviewApiDto>> {
    require_permission(&principal, Permission::NotificationCreate)?;
    let kind = build_template_kind(&name, body);
    let preview = preview_email_template(&kind);
    Ok(Json(preview.into()))
}

#[utoipa::path(
    post,
    path = "/admin/notifications/test-email",
    tag = "Notifications (admin)",
    request_body = TestEmailRequestDto,
    responses((status = 200, body = TestEmailResponseApiDto))
)]
pub async fn admin_test_email(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<TestEmailRequestDto>,
) -> HttpResult<Json<TestEmailResponseApiDto>> {
    require_permission(&principal, Permission::NotificationCreate)?;
    let mut smtp_cfg = state.config.system().await.notifications;
    if let Some(enabled) = body.enabled {
        smtp_cfg.smtp_enabled = enabled;
    }
    if let Some(host) = body.host {
        smtp_cfg.smtp_host = host;
    }
    if let Some(port) = body.port {
        smtp_cfg.smtp_port = port;
    }
    if let Some(user) = body.username {
        smtp_cfg.smtp_username = user;
    }
    if let Some(pass) = body.password {
        smtp_cfg.smtp_password = pass;
    }
    if let Some(from) = body.from {
        smtp_cfg.smtp_from = from;
    }

    let dispatcher = EmailDispatcher::new(smtp_cfg, state.config.app.timeouts.clone());
    let _transport = dispatcher.build_transport()?;
    if let Some(to) = body.to {
        dispatcher
            .send_raw(&to, "Immich Test Email", "<p>Immich SMTP test succeeded.</p>", Some("Immich SMTP test succeeded."))
            .await?;
    }
    Ok(Json(TestEmailResponseApiDto {
        message_id: format!("<test-{}@immich-rs>", Uuid::now_v7()),
    }))
}
