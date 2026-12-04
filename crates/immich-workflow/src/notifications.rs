use chrono::{DateTime, Duration as ChronoDuration, Utc};
use immich_config::SystemConfigNotificationsDto;
use immich_core::{
    with_timeout, ApiError, ApiResult, NotificationId, NotificationLevel, NotificationType,
    RealtimeHub, TimeoutPolicy, UserGroupId, UserId,
};
use immich_db::Db;
use lettre::message::{Mailbox, MultiPart};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::HashSet;
use std::sync::Arc;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NotificationDto {
    pub id: NotificationId,
    pub user_id: Option<UserId>,
    pub level: NotificationLevel,
    #[serde(rename = "type")]
    pub notification_type: NotificationType,
    pub title: String,
    pub description: Option<String>,
    pub data: Option<serde_json::Value>,
    pub read_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateNotificationInput {
    pub user_id: Option<UserId>,
    #[serde(default = "default_level")]
    pub level: NotificationLevel,
    #[serde(default = "default_type", rename = "type")]
    pub notification_type: NotificationType,
    pub title: String,
    pub description: Option<String>,
    pub data: Option<serde_json::Value>,
}

fn default_level() -> NotificationLevel {
    NotificationLevel::Info
}

fn default_type() -> NotificationType {
    NotificationType::SystemMessage
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GroupNotificationInput {
    #[serde(default = "default_level")]
    pub level: NotificationLevel,
    #[serde(default = "default_type", rename = "type")]
    pub notification_type: NotificationType,
    pub digest_key: String,
    pub title: String,
    pub description: Option<String>,
    pub item_summary: Option<String>,
    pub data: Option<serde_json::Value>,
    pub exclude_user_id: Option<UserId>,
    #[serde(default = "default_digest_window_secs")]
    pub digest_window_secs: i64,
}

fn default_digest_window_secs() -> i64 {
    300
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListNotificationsFilter {
    pub unread_only: bool,
    pub include_global: bool,
    pub level: Option<NotificationLevel>,
    #[serde(rename = "type")]
    pub notification_type: Option<NotificationType>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateNotificationInput {
    pub is_read: Option<bool>,
}

#[derive(Clone)]
pub struct NotificationService {
    db: Db,
    realtime: Option<Arc<dyn RealtimeHub>>,
}

impl NotificationService {
    pub fn new(db: Db) -> Self {
        Self { db, realtime: None }
    }

    pub fn with_realtime(db: Db, realtime: Arc<dyn RealtimeHub>) -> Self {
        Self {
            db,
            realtime: Some(realtime),
        }
    }

    pub async fn create(&self, input: CreateNotificationInput) -> ApiResult<NotificationDto> {
        if input.title.trim().is_empty() {
            return Err(ApiError::BadRequest(
                "notification title must not be empty".into(),
            ));
        }
        let level_str = level_to_str(input.level);
        let type_str = type_to_str(input.notification_type);

        let row = sqlx::query(
            "INSERT INTO notifications (user_id, level, type, title, description, data)
             VALUES ($1, $2, $3, $4, $5, $6)
             RETURNING id, user_id, level, type, title, description, data, read_at, created_at, updated_at",
        )
        .bind(input.user_id.map(|u| u.into_inner()))
        .bind(level_str)
        .bind(type_str)
        .bind(input.title.trim())
        .bind(input.description.as_deref())
        .bind(&input.data)
        .fetch_one(self.db.pool())
        .await?;

        let dto = row_to_notification_dto(&row);
        self.emit_realtime(&dto).await;
        Ok(dto)
    }

    /// Create or coalesce digested notifications for every member of a user group.
    /// Within `digest_window_secs`, multiple events sharing `(user_id, type, digest_key)`
    /// on an unread notification update that notification's count & summary instead of spamming.
    pub async fn create_for_group_digested(
        &self,
        group_id: UserGroupId,
        input: GroupNotificationInput,
    ) -> ApiResult<Vec<NotificationDto>> {
        if input.title.trim().is_empty() {
            return Err(ApiError::BadRequest(
                "notification title must not be empty".into(),
            ));
        }
        if input.digest_key.trim().is_empty() {
            return Err(ApiError::BadRequest(
                "digest_key must not be empty".into(),
            ));
        }

        let owner_opt: Option<Uuid> = sqlx::query_scalar(
            "SELECT owner_id FROM user_groups WHERE id = $1 AND deleted_at IS NULL",
        )
        .bind(group_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(owner_uuid) = owner_opt else {
            return Err(ApiError::NotFound(format!("user group {group_id} not found")));
        };

        let member_rows: Vec<Uuid> = sqlx::query_scalar(
            "SELECT user_id FROM user_group_members WHERE group_id = $1",
        )
        .bind(group_id.into_inner())
        .fetch_all(self.db.pool())
        .await?;

        let mut recipients = HashSet::new();
        recipients.insert(owner_uuid);
        for m in member_rows {
            recipients.insert(m);
        }
        if let Some(excluded) = input.exclude_user_id {
            recipients.remove(&excluded.into_inner());
        }

        let level_str = level_to_str(input.level);
        let type_str = type_to_str(input.notification_type);
        let window_secs = input.digest_window_secs.max(0);
        let mut results = Vec::with_capacity(recipients.len());

        let mut tx = self.db.begin().await?;
        for recipient_uuid in recipients {
            let existing = if window_secs > 0 {
                sqlx::query(
                    "SELECT id, data
                       FROM notifications
                      WHERE user_id = $1
                        AND type = $2
                        AND deleted_at IS NULL
                        AND read_at IS NULL
                        AND data->>'digestKey' = $3
                        AND updated_at >= clock_timestamp() - make_interval(secs => $4)
                      ORDER BY updated_at DESC
                      LIMIT 1
                      FOR UPDATE",
                )
                .bind(recipient_uuid)
                .bind(type_str)
                .bind(&input.digest_key)
                .bind(window_secs as f64)
                .fetch_optional(tx.as_conn())
                .await?
            } else {
                None
            };

            let row = if let Some(existing_row) = existing {
                let existing_id: Uuid = existing_row.get("id");
                let mut data_obj = existing_row
                    .get::<Option<serde_json::Value>, _>("data")
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();

                let prev_count = data_obj
                    .get("digestCount")
                    .and_then(|v| v.as_i64())
                    .unwrap_or(1);
                let new_count = prev_count + 1;
                data_obj.insert("digestKey".into(), serde_json::json!(input.digest_key));
                data_obj.insert("digestCount".into(), serde_json::json!(new_count));
                data_obj.insert(
                    "groupId".into(),
                    serde_json::json!(group_id.into_inner().to_string()),
                );
                if let Some(ref summary) = input.item_summary {
                    let mut items = data_obj
                        .get("digestItems")
                        .and_then(|v| v.as_array().cloned())
                        .unwrap_or_default();
                    if items.len() < 20 {
                        items.push(serde_json::json!(summary));
                    }
                    data_obj.insert("digestItems".into(), serde_json::Value::Array(items));
                }
                if let Some(serde_json::Value::Object(extra)) = &input.data {
                    for (k, v) in extra {
                        data_obj.entry(k.clone()).or_insert_with(|| v.clone());
                    }
                }

                let merged_desc = input.description.clone().unwrap_or_else(|| {
                    format!("{new_count} updates in group notification")
                });

                sqlx::query(
                    "UPDATE notifications
                        SET title = $2,
                            description = $3,
                            data = $4
                      WHERE id = $1
                     RETURNING id, user_id, level, type, title, description, data, read_at, created_at, updated_at",
                )
                .bind(existing_id)
                .bind(input.title.trim())
                .bind(&merged_desc)
                .bind(serde_json::Value::Object(data_obj))
                .fetch_one(tx.as_conn())
                .await?
            } else {
                let mut data_obj = input
                    .data
                    .as_ref()
                    .and_then(|v| v.as_object().cloned())
                    .unwrap_or_default();
                data_obj.insert("digestKey".into(), serde_json::json!(input.digest_key));
                data_obj.insert("digestCount".into(), serde_json::json!(1));
                data_obj.insert(
                    "groupId".into(),
                    serde_json::json!(group_id.into_inner().to_string()),
                );
                if let Some(ref summary) = input.item_summary {
                    data_obj.insert("digestItems".into(), serde_json::json!([summary]));
                }

                sqlx::query(
                    "INSERT INTO notifications (user_id, level, type, title, description, data)
                     VALUES ($1, $2, $3, $4, $5, $6)
                     RETURNING id, user_id, level, type, title, description, data, read_at, created_at, updated_at",
                )
                .bind(recipient_uuid)
                .bind(level_str)
                .bind(type_str)
                .bind(input.title.trim())
                .bind(input.description.as_deref())
                .bind(serde_json::Value::Object(data_obj))
                .fetch_one(tx.as_conn())
                .await?
            };

            results.push(row_to_notification_dto(&row));
        }

        tx.commit().await?;

        for dto in &results {
            self.emit_realtime(dto).await;
        }
        Ok(results)
    }

    pub async fn list(
        &self,
        user_id: UserId,
        filter: ListNotificationsFilter,
    ) -> ApiResult<Vec<NotificationDto>> {
        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT id, user_id, level, type, title, description, data, read_at, created_at, updated_at
               FROM notifications
              WHERE deleted_at IS NULL",
        );

        if filter.include_global {
            qb.push(" AND (user_id = ");
            qb.push_bind(user_id.into_inner());
            qb.push(" OR user_id IS NULL)");
        } else {
            qb.push(" AND user_id = ");
            qb.push_bind(user_id.into_inner());
        }

        if filter.unread_only {
            qb.push(" AND read_at IS NULL");
        }
        if let Some(level) = filter.level {
            qb.push(" AND level = ");
            qb.push_bind(level_to_str(level));
        }
        if let Some(nt) = filter.notification_type {
            qb.push(" AND type = ");
            qb.push_bind(type_to_str(nt));
        }

        let limit = filter.limit.unwrap_or(100).clamp(1, 500);
        qb.push(" ORDER BY created_at DESC LIMIT ");
        qb.push_bind(limit);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        Ok(rows.iter().map(row_to_notification_dto).collect())
    }

    pub async fn get(&self, user_id: UserId, id: NotificationId) -> ApiResult<NotificationDto> {
        let row = sqlx::query(
            "SELECT id, user_id, level, type, title, description, data, read_at, created_at, updated_at
               FROM notifications
              WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL",
        )
        .bind(id.into_inner())
        .bind(user_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?
        .ok_or_else(|| ApiError::NotFound(format!("notification {id} not found")))?;

        Ok(row_to_notification_dto(&row))
    }

    pub async fn update(
        &self,
        user_id: UserId,
        id: NotificationId,
        input: UpdateNotificationInput,
    ) -> ApiResult<NotificationDto> {
        let row = match input.is_read {
            Some(true) => {
                sqlx::query(
                    "UPDATE notifications
                        SET read_at = COALESCE(read_at, clock_timestamp())
                      WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL
                     RETURNING id, user_id, level, type, title, description, data, read_at, created_at, updated_at",
                )
                .bind(id.into_inner())
                .bind(user_id.into_inner())
                .fetch_optional(self.db.pool())
                .await?
            }
            Some(false) => {
                sqlx::query(
                    "UPDATE notifications
                        SET read_at = NULL
                      WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL
                     RETURNING id, user_id, level, type, title, description, data, read_at, created_at, updated_at",
                )
                .bind(id.into_inner())
                .bind(user_id.into_inner())
                .fetch_optional(self.db.pool())
                .await?
            }
            None => return self.get(user_id, id).await,
        };

        let row = row.ok_or_else(|| ApiError::NotFound(format!("notification {id} not found")))?;
        Ok(row_to_notification_dto(&row))
    }

    pub async fn bulk_update(
        &self,
        user_id: UserId,
        ids: &[NotificationId],
        read: bool,
    ) -> ApiResult<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let raw_ids: Vec<Uuid> = ids.iter().map(|id| id.into_inner()).collect();
        let res = if read {
            sqlx::query(
                "UPDATE notifications
                    SET read_at = COALESCE(read_at, clock_timestamp())
                  WHERE id = ANY($1) AND user_id = $2 AND deleted_at IS NULL",
            )
            .bind(&raw_ids)
            .bind(user_id.into_inner())
            .execute(self.db.pool())
            .await?
        } else {
            sqlx::query(
                "UPDATE notifications
                    SET read_at = NULL
                  WHERE id = ANY($1) AND user_id = $2 AND deleted_at IS NULL",
            )
            .bind(&raw_ids)
            .bind(user_id.into_inner())
            .execute(self.db.pool())
            .await?
        };
        Ok(res.rows_affected())
    }

    pub async fn delete(&self, user_id: UserId, id: NotificationId) -> ApiResult<()> {
        let res = sqlx::query(
            "UPDATE notifications
                SET deleted_at = clock_timestamp()
              WHERE id = $1 AND user_id = $2 AND deleted_at IS NULL",
        )
        .bind(id.into_inner())
        .bind(user_id.into_inner())
        .execute(self.db.pool())
        .await?;
        if res.rows_affected() == 0 {
            return Err(ApiError::NotFound(format!("notification {id} not found")));
        }
        Ok(())
    }

    pub async fn bulk_delete(&self, user_id: UserId, ids: &[NotificationId]) -> ApiResult<u64> {
        if ids.is_empty() {
            return Ok(0);
        }
        let raw_ids: Vec<Uuid> = ids.iter().map(|id| id.into_inner()).collect();
        let res = sqlx::query(
            "UPDATE notifications
                SET deleted_at = clock_timestamp()
              WHERE id = ANY($1) AND user_id = $2 AND deleted_at IS NULL",
        )
        .bind(&raw_ids)
        .bind(user_id.into_inner())
        .execute(self.db.pool())
        .await?;
        Ok(res.rows_affected())
    }

    pub async fn cleanup_old(&self, older_than: ChronoDuration) -> ApiResult<u64> {
        let cutoff = Utc::now() - older_than;
        let res = sqlx::query(
            "DELETE FROM notifications
              WHERE (deleted_at IS NOT NULL AND deleted_at < $1)
                 OR (read_at IS NOT NULL AND created_at < $1)",
        )
        .bind(cutoff)
        .execute(self.db.pool())
        .await?;
        Ok(res.rows_affected())
    }

    async fn emit_realtime(&self, dto: &NotificationDto) {
        if let (Some(hub), Some(uid)) = (&self.realtime, dto.user_id)
            && let Ok(payload) = serde_json::to_value(dto)
        {
            let _ = hub.emit_to_user(uid, "on_notification", payload).await;
        }
    }
}

// ---------- Email Templates & SMTP Dispatcher ----------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "template", rename_all = "camelCase")]
pub enum EmailTemplateKind {
    AlbumInvite {
        inviter_name: String,
        album_name: String,
        album_url: String,
    },
    AlbumUpdate {
        updater_name: String,
        album_name: String,
        asset_count: usize,
        album_url: String,
    },
    UserSignup {
        user_name: String,
        email: String,
        server_url: String,
        temp_password: Option<String>,
    },
    Custom {
        subject: String,
        heading: String,
        body_html: String,
        body_text: Option<String>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RenderedEmail {
    pub subject: String,
    pub html: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EmailPreviewDto {
    pub subject: String,
    pub html: String,
    pub text: String,
}

pub fn render_email_template(template: &EmailTemplateKind) -> RenderedEmail {
    match template {
        EmailTemplateKind::AlbumInvite {
            inviter_name,
            album_name,
            album_url,
        } => {
            let subject = format!("{inviter_name} invited you to album \"{album_name}\"");
            let inv_esc = escape_html(inviter_name);
            let alb_esc = escape_html(album_name);
            let url_esc = escape_html(album_url);
            let html = wrap_email_layout(
                &subject,
                &format!(
                    "<h2>You were invited to an album</h2>\
                     <p><strong>{inv_esc}</strong> shared the album <strong>{alb_esc}</strong> with you on Immich.</p>\
                     <p><a href=\"{url_esc}\">Open Album</a></p>"
                ),
            );
            let text = format!(
                "{inviter_name} shared the album \"{album_name}\" with you on Immich.\nOpen Album: {album_url}"
            );
            RenderedEmail {
                subject,
                html,
                text,
            }
        }
        EmailTemplateKind::AlbumUpdate {
            updater_name,
            album_name,
            asset_count,
            album_url,
        } => {
            let noun = if *asset_count == 1 { "item" } else { "items" };
            let subject = format!("{updater_name} added {asset_count} {noun} to \"{album_name}\"");
            let upd_esc = escape_html(updater_name);
            let alb_esc = escape_html(album_name);
            let url_esc = escape_html(album_url);
            let html = wrap_email_layout(
                &subject,
                &format!(
                    "<h2>Album updated</h2>\
                     <p><strong>{upd_esc}</strong> added {asset_count} {noun} to <strong>{alb_esc}</strong>.</p>\
                     <p><a href=\"{url_esc}\">View Album</a></p>"
                ),
            );
            let text = format!(
                "{updater_name} added {asset_count} {noun} to \"{album_name}\".\nView Album: {album_url}"
            );
            RenderedEmail {
                subject,
                html,
                text,
            }
        }
        EmailTemplateKind::UserSignup {
            user_name,
            email,
            server_url,
            temp_password,
        } => {
            let subject = "Welcome to Immich".to_string();
            let name_esc = escape_html(user_name);
            let email_esc = escape_html(email);
            let url_esc = escape_html(server_url);
            let pw_section_html = temp_password
                .as_ref()
                .map(|pw| {
                    format!(
                        "<p>Temporary password: <code>{}</code></p>",
                        escape_html(pw)
                    )
                })
                .unwrap_or_default();
            let pw_section_text = temp_password
                .as_ref()
                .map(|pw| format!("\nTemporary password: {pw}"))
                .unwrap_or_default();

            let html = wrap_email_layout(
                &subject,
                &format!(
                    "<h2>Welcome to Immich, {name_esc}!</h2>\
                     <p>Your account (<code>{email_esc}</code>) has been created.</p>\
                     {pw_section_html}\
                     <p><a href=\"{url_esc}\">Sign in to Immich</a></p>"
                ),
            );
            let text = format!(
                "Welcome to Immich, {user_name}!\nAccount: {email}{pw_section_text}\nSign in: {server_url}"
            );
            RenderedEmail {
                subject,
                html,
                text,
            }
        }
        EmailTemplateKind::Custom {
            subject,
            heading,
            body_html,
            body_text,
        } => {
            let head_esc = escape_html(heading);
            let html = wrap_email_layout(subject, &format!("<h2>{head_esc}</h2>{body_html}"));
            let text = body_text
                .clone()
                .unwrap_or_else(|| format!("{heading}\n\n{body_html}"));
            RenderedEmail {
                subject: subject.clone(),
                html,
                text,
            }
        }
    }
}

pub fn preview_email_template(template: &EmailTemplateKind) -> EmailPreviewDto {
    let rendered = render_email_template(template);
    EmailPreviewDto {
        subject: rendered.subject,
        html: rendered.html,
        text: rendered.text,
    }
}

fn wrap_email_layout(title: &str, inner_html: &str) -> String {
    let title_esc = escape_html(title);
    format!(
        "<!DOCTYPE html><html><head><meta charset=\"utf-8\"><title>{title_esc}</title></head>\
         <body style=\"font-family:system-ui,-apple-system,sans-serif;color:#111827;max-width:600px;margin:24px auto;padding:16px;\">\
         {inner_html}\
         </body></html>"
    )
}

fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

#[derive(Clone)]
pub struct EmailDispatcher {
    config: SystemConfigNotificationsDto,
    timeouts: TimeoutPolicy,
}

impl EmailDispatcher {
    pub fn new(config: SystemConfigNotificationsDto, timeouts: TimeoutPolicy) -> Self {
        Self { config, timeouts }
    }

    pub fn build_transport(&self) -> ApiResult<AsyncSmtpTransport<Tokio1Executor>> {
        if !self.config.smtp_enabled {
            return Err(ApiError::BadRequest("SMTP notifications are disabled".into()));
        }
        if self.config.smtp_host.trim().is_empty() {
            return Err(ApiError::BadRequest("SMTP host is not configured".into()));
        }

        let timeout = self.timeouts.outbound_http();
        let mut builder = match self.config.smtp_port {
            465 => AsyncSmtpTransport::<Tokio1Executor>::relay(&self.config.smtp_host)
                .map_err(|e| ApiError::Internal(format!("invalid SMTP TLS relay config: {e}")))?,
            587 => AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&self.config.smtp_host)
                .map_err(|e| {
                    ApiError::Internal(format!("invalid SMTP STARTTLS relay config: {e}"))
                })?,
            port => AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&self.config.smtp_host)
                .port(port),
        }
        .timeout(Some(timeout));

        if !self.config.smtp_username.is_empty() || !self.config.smtp_password.is_empty() {
            builder = builder.credentials(Credentials::new(
                self.config.smtp_username.clone(),
                self.config.smtp_password.clone(),
            ));
        }

        Ok(builder.build())
    }

    pub async fn send_template(&self, to: &str, template: &EmailTemplateKind) -> ApiResult<()> {
        let rendered = render_email_template(template);
        self.send_raw(to, &rendered.subject, &rendered.html, Some(&rendered.text))
            .await
    }

    pub async fn send_raw(
        &self,
        to: &str,
        subject: &str,
        html_body: &str,
        text_body: Option<&str>,
    ) -> ApiResult<()> {
        let transport = self.build_transport()?;
        let from_addr: Mailbox = self
            .config
            .smtp_from
            .parse()
            .map_err(|e| ApiError::BadRequest(format!("invalid smtp_from address: {e}")))?;
        let to_addr: Mailbox = to
            .parse()
            .map_err(|e| ApiError::BadRequest(format!("invalid recipient email '{to}': {e}")))?;

        let plain = text_body.unwrap_or(html_body).to_string();
        let msg = Message::builder()
            .from(from_addr)
            .to(to_addr)
            .subject(subject)
            .multipart(MultiPart::alternative_plain_html(plain, html_body.to_string()))
            .map_err(|e| ApiError::Internal(format!("build email message: {e}")))?;

        let timeout = self.timeouts.outbound_http();
        with_timeout(timeout, "smtp send", async move {
            transport
                .send(msg)
                .await
                .map_err(|e| ApiError::ServiceUnavailable(format!("SMTP send failed: {e}")))?;
            Ok(())
        })
        .await
    }
}

pub fn level_to_str(level: NotificationLevel) -> &'static str {
    match level {
        NotificationLevel::Success => "success",
        NotificationLevel::Error => "error",
        NotificationLevel::Warning => "warning",
        NotificationLevel::Info => "info",
    }
}

pub fn level_from_str(s: &str) -> NotificationLevel {
    match s {
        "success" => NotificationLevel::Success,
        "error" => NotificationLevel::Error,
        "warning" => NotificationLevel::Warning,
        _ => NotificationLevel::Info,
    }
}

pub fn type_to_str(t: NotificationType) -> &'static str {
    match t {
        NotificationType::JobFailed => "JobFailed",
        NotificationType::BackupFailed => "BackupFailed",
        NotificationType::SystemMessage => "SystemMessage",
        NotificationType::AlbumInvite => "AlbumInvite",
        NotificationType::AlbumUpdate => "AlbumUpdate",
        NotificationType::ClusterGroupRequest => "ClusterGroupRequest",
        NotificationType::Custom => "Custom",
    }
}

pub fn type_from_str(s: &str) -> NotificationType {
    match s {
        "JobFailed" => NotificationType::JobFailed,
        "BackupFailed" => NotificationType::BackupFailed,
        "SystemMessage" => NotificationType::SystemMessage,
        "AlbumInvite" => NotificationType::AlbumInvite,
        "AlbumUpdate" => NotificationType::AlbumUpdate,
        "ClusterGroupRequest" => NotificationType::ClusterGroupRequest,
        _ => NotificationType::Custom,
    }
}

fn row_to_notification_dto(row: &sqlx::postgres::PgRow) -> NotificationDto {
    let level_raw: String = row.get("level");
    let type_raw: String = row.get("type");
    NotificationDto {
        id: NotificationId::from_uuid(row.get("id")),
        user_id: row.get::<Option<Uuid>, _>("user_id").map(UserId::from_uuid),
        level: level_from_str(&level_raw),
        notification_type: type_from_str(&type_raw),
        title: row.get("title"),
        description: row.get("description"),
        data: row.get("data"),
        read_at: row.get("read_at"),
        created_at: row.get("created_at"),
        updated_at: row.get("updated_at"),
    }
}
