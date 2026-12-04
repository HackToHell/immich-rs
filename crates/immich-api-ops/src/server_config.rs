use crate::dtos::{
    AdminConfigUpdateDto, AdminOnboardingDto, LicenseKeyDto, LicenseResponseDto,
    ReverseGeocodingStateResponseDto, ServerAboutResponseDto, ServerApkLinksDto, ServerConfigDto,
    ServerFeaturesDto, ServerMediaTypesResponseDto, ServerPingResponseDto, ServerStatsResponseDto,
    ServerStorageResponseDto, ServerVersionHistoryResponseDto, ServerVersionResponseDto,
    StorageTemplateConfigResponseDto, StorageTemplatePreviewRequestDto,
    StorageTemplatePreviewResponseDto, SystemConfigTemplateStorageOptionDto, UsageByUserDto,
    UserConfigDto, VersionCheckStateResponseDto,
};
use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use chrono::Utc;
use immich_api_core::{require_permission, AdminUser, AppState, AuthUser, HttpResult};
use immich_config::{
    render_storage_template, storage_template_options, PublicConfigDto, SystemConfigDto,
    TemplateContext,
};
use immich_core::{ApiError, Permission, UserId};
use sqlx::Row;
use std::path::PathBuf;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

const SYSTEM_CONFIG_KEY: &str = "system-config";
const ADMIN_ONBOARDING_KEY: &str = "admin-onboarding";
const SERVER_LICENSE_KEY: &str = "server-license";
const VERSION_CHECK_KEY: &str = "version-check-state";
const REVERSE_GEOCODING_KEY: &str = "reverse-geocoding-state";
const MAINTENANCE_MODE_KEY: &str = "maintenance-mode";

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        // Server (14 routes)
        .routes(routes!(server_ping))
        .routes(routes!(server_version))
        .routes(routes!(server_version_history))
        .routes(routes!(server_version_check))
        .routes(routes!(server_about))
        .routes(routes!(server_features))
        .routes(routes!(server_config))
        .routes(routes!(server_media_types))
        .routes(routes!(server_apk_links))
        .routes(routes!(server_storage))
        .routes(routes!(server_statistics))
        .routes(routes!(
            get_server_license,
            set_server_license,
            delete_server_license
        ))
        // Layered Config + System Config + System Metadata (17 routes)
        .routes(routes!(get_public_config))
        .routes(routes!(get_public_config_defaults))
        .routes(routes!(get_user_config))
        .routes(routes!(get_user_config_defaults))
        .routes(routes!(get_admin_config, update_admin_config))
        .routes(routes!(get_admin_config_defaults))
        .routes(routes!(get_admin_storage_template))
        .routes(routes!(preview_admin_storage_template))
        .routes(routes!(get_system_config, update_system_config))
        .routes(routes!(get_system_config_defaults))
        .routes(routes!(get_system_config_storage_template_options))
        .routes(routes!(
            get_admin_onboarding,
            set_admin_onboarding
        ))
        .routes(routes!(get_reverse_geocoding_state))
        .routes(routes!(get_version_check_state))
}

async fn load_metadata_json(state: &AppState, key: &str) -> Result<Option<serde_json::Value>, ApiError> {
    let val: Option<serde_json::Value> =
        sqlx::query_scalar("SELECT value FROM system_metadata WHERE key = $1")
            .bind(key)
            .fetch_optional(state.db.pool())
            .await?;
    Ok(val)
}

async fn save_metadata_json(
    state: &AppState,
    key: &str,
    val: &serde_json::Value,
) -> Result<(), ApiError> {
    sqlx::query(
        "INSERT INTO system_metadata (key, value)
         VALUES ($1, $2)
         ON CONFLICT (key)
         DO UPDATE SET value = EXCLUDED.value, updated_at = clock_timestamp()",
    )
    .bind(key)
    .bind(val)
    .execute(state.db.pool())
    .await?;
    Ok(())
}

async fn effective_system_config(state: &AppState) -> Result<SystemConfigDto, ApiError> {
    if let Some(val) = load_metadata_json(state, SYSTEM_CONFIG_KEY).await?
        && let Ok(parsed) = serde_json::from_value::<SystemConfigDto>(val)
    {
        return Ok(parsed);
    }
    Ok(state.config.system().await)
}

async fn persist_system_config(
    state: &AppState,
    next: SystemConfigDto,
) -> Result<SystemConfigDto, ApiError> {
    let val = serde_json::to_value(&next)
        .map_err(|e| ApiError::Internal(format!("serialize system config: {e}")))?;
    save_metadata_json(state, SYSTEM_CONFIG_KEY, &val).await?;
    state.config.update_system(next.clone()).await;
    Ok(next)
}

// ---------- Server Routes ----------

#[utoipa::path(
    get,
    path = "/server/ping",
    tag = "Server",
    responses((status = 200, body = ServerPingResponseDto))
)]
pub async fn server_ping() -> Json<ServerPingResponseDto> {
    Json(ServerPingResponseDto {
        res: "pong".to_string(),
    })
}

#[utoipa::path(
    get,
    path = "/server/version",
    tag = "Server",
    responses((status = 200, body = ServerVersionResponseDto))
)]
pub async fn server_version() -> Json<ServerVersionResponseDto> {
    Json(ServerVersionResponseDto {
        major: 3,
        minor: 4,
        patch: 2,
        feature_level: 1,
        prerelease: None,
    })
}

#[utoipa::path(
    get,
    path = "/server/version-history",
    tag = "Server",
    responses((status = 200, body = Vec<ServerVersionHistoryResponseDto>))
)]
pub async fn server_version_history(
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<ServerVersionHistoryResponseDto>>> {
    let rows = sqlx::query(
        "SELECT id, version, created_at FROM version_history ORDER BY created_at DESC",
    )
    .fetch_all(state.db.pool())
    .await?;

    if rows.is_empty() {
        return Ok(Json(vec![ServerVersionHistoryResponseDto {
            id: Uuid::now_v7(),
            version: "3.4.2".to_string(),
            created_at: state.now(),
        }]));
    }

    let items = rows
        .into_iter()
        .map(|r| ServerVersionHistoryResponseDto {
            id: r.get("id"),
            version: r.get("version"),
            created_at: r.get("created_at"),
        })
        .collect();
    Ok(Json(items))
}

#[utoipa::path(
    get,
    path = "/server/version-check",
    tag = "Server",
    responses((status = 200, body = VersionCheckStateResponseDto))
)]
pub async fn server_version_check(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<VersionCheckStateResponseDto>> {
    require_permission(&principal, Permission::ServerVersionCheck)?;
    let dto = read_version_check_state(&state).await?;
    Ok(Json(dto))
}

#[utoipa::path(
    get,
    path = "/server/about",
    tag = "Server",
    responses((status = 200, body = ServerAboutResponseDto))
)]
pub async fn server_about(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<ServerAboutResponseDto>> {
    require_permission(&principal, Permission::ServerAbout)?;
    let licensed = load_metadata_json(&state, SERVER_LICENSE_KEY).await?.is_some();
    Ok(Json(ServerAboutResponseDto {
        version: "v3.4.2".to_string(),
        version_url: "https://github.com/immich-app/immich/releases/tag/v3.4.2".to_string(),
        licensed,
        repository: "immich-app/immich".to_string(),
        repository_url: "https://github.com/immich-app/immich".to_string(),
        ffmpeg: "7.0".to_string(),
        exiftool: "13.00".to_string(),
        imagemagick: "7.1".to_string(),
        libvips: "8.15".to_string(),
        nodejs: "rust-1.90".to_string(),
        source_ref: "v3.4.2".to_string(),
    }))
}

#[utoipa::path(
    get,
    path = "/server/features",
    tag = "Server",
    responses((status = 200, body = ServerFeaturesDto))
)]
pub async fn server_features(
    State(state): State<AppState>,
) -> HttpResult<Json<ServerFeaturesDto>> {
    let cfg = effective_system_config(&state).await?;
    Ok(Json(ServerFeaturesDto {
        backups: cfg.backup.enabled,
        config_file: false,
        duplicate_detection: cfg.machine_learning.enabled
            && cfg.machine_learning.duplicate_detection_enabled,
        email: cfg.notifications.smtp_enabled,
        facial_recognition: cfg.machine_learning.enabled
            && cfg.machine_learning.facial_recognition_enabled,
        import_faces: false,
        map: cfg.map_enabled,
        oauth: cfg.oauth.enabled,
        oauth_auto_launch: cfg.oauth.auto_launch,
        ocr: cfg.machine_learning.enabled && cfg.machine_learning.ocr_enabled,
        password_login: cfg.password_login.enabled,
        realtime_transcoding: cfg.ffmpeg.hls_enabled,
        reverse_geocoding: cfg.reverse_geocoding.enabled,
        search: true,
        sidecar: true,
        smart_search: cfg.machine_learning.enabled && cfg.machine_learning.clip_enabled,
        trash: cfg.trash.enabled,
    }))
}

#[utoipa::path(
    get,
    path = "/server/config",
    tag = "Server",
    responses((status = 200, body = ServerConfigDto))
)]
pub async fn server_config(State(state): State<AppState>) -> HttpResult<Json<ServerConfigDto>> {
    let cfg = effective_system_config(&state).await?;
    let is_initialized: bool = sqlx::query_scalar(
        "SELECT EXISTS(SELECT 1 FROM users WHERE is_admin = true AND deleted_at IS NULL)",
    )
    .fetch_one(state.db.pool())
    .await?;
    let is_onboarded = load_metadata_json(&state, ADMIN_ONBOARDING_KEY)
        .await?
        .and_then(|v| v.get("isOnboarded").and_then(|b| b.as_bool()))
        .unwrap_or(false);
    let maintenance_mode = load_metadata_json(&state, MAINTENANCE_MODE_KEY)
        .await?
        .and_then(|v| v.get("active").and_then(|b| b.as_bool()))
        .unwrap_or(false);

    Ok(Json(ServerConfigDto {
        external_domain: cfg.server.external_domain,
        is_initialized,
        is_onboarded,
        login_page_message: cfg.server.login_page_message,
        maintenance_mode,
        map_dark_style_url: "https://tiles.immich.cloud/v1/style/dark.json".to_string(),
        map_light_style_url: "https://tiles.immich.cloud/v1/style/light.json".to_string(),
        min_faces: cfg.machine_learning.facial_recognition_min_faces,
        oauth_account_management_url: String::new(),
        oauth_button_text: cfg.oauth.button_text,
        public_users: cfg.server.public_users,
        trash_days: if cfg.trash.enabled { cfg.trash.days } else { 0 },
        user_delete_delay: 7,
    }))
}

#[utoipa::path(
    get,
    path = "/server/media-types",
    tag = "Server",
    responses((status = 200, body = ServerMediaTypesResponseDto))
)]
pub async fn server_media_types() -> Json<ServerMediaTypesResponseDto> {
    Json(ServerMediaTypesResponseDto {
        image: vec![
            ".avif", ".bmp", ".dng", ".gif", ".heic", ".heif", ".jpeg", ".jpg", ".jxl", ".png",
            ".raw", ".cr2", ".nef", ".arw", ".raf", ".rw2", ".orf", ".tif", ".tiff", ".webp",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        video: vec![
            ".3gp", ".avi", ".flv", ".insv", ".m2t", ".m2ts", ".m4v", ".mkv", ".mov", ".mp4",
            ".mpe", ".mpeg", ".mpg", ".mts", ".webm", ".wmv",
        ]
        .into_iter()
        .map(String::from)
        .collect(),
        sidecar: vec![".xmp".to_string()],
    })
}

#[utoipa::path(
    get,
    path = "/server/apk-links",
    tag = "Server",
    responses((status = 200, body = ServerApkLinksDto))
)]
pub async fn server_apk_links(AuthUser(principal): AuthUser) -> HttpResult<Json<ServerApkLinksDto>> {
    require_permission(&principal, Permission::ServerApkLinks)?;
    let base = "https://github.com/immich-app/immich/releases/download/v3.4.2";
    Ok(Json(ServerApkLinksDto {
        arm64v8a: format!("{base}/app-arm64-v8a-release.apk"),
        armeabiv7a: format!("{base}/app-armeabi-v7a-release.apk"),
        universal: format!("{base}/app-universal-release.apk"),
        x86_64: format!("{base}/app-x86_64-release.apk"),
    }))
}

#[utoipa::path(
    get,
    path = "/server/storage",
    tag = "Server",
    responses((status = 200, body = ServerStorageResponseDto))
)]
pub async fn server_storage(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<ServerStorageResponseDto>> {
    require_permission(&principal, Permission::ServerStorage)?;
    let media_loc = state.config.app.media_location.clone();
    let stats = tokio::task::spawn_blocking(move || inspect_disk_usage(media_loc))
        .await
        .map_err(|e| ApiError::Internal(format!("storage inspection failed: {e}")))?;
    Ok(Json(stats))
}

fn inspect_disk_usage(path: PathBuf) -> ServerStorageResponseDto {
    let target = if path.exists() {
        path
    } else {
        std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."))
    };

    let output = std::process::Command::new("df")
        .arg("-k")
        .arg(&target)
        .output();

    if let Ok(out) = output
        && out.status.success()
    {
        let stdout = String::from_utf8_lossy(&out.stdout);
        if let Some(line) = stdout.lines().nth(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() >= 4
                && let (Ok(total_kb), Ok(used_kb), Ok(avail_kb)) = (
                    cols[1].parse::<i64>(),
                    cols[2].parse::<i64>(),
                    cols[3].parse::<i64>(),
                )
            {
                let total = total_kb.saturating_mul(1024);
                let used = used_kb.saturating_mul(1024);
                let avail = avail_kb.saturating_mul(1024);
                let pct = if total > 0 {
                    ((used as f64 / total as f64) * 10000.0).round() / 100.0
                } else {
                    0.0
                };
                return ServerStorageResponseDto {
                    disk_available: format_bytes(avail),
                    disk_available_raw: avail,
                    disk_size: format_bytes(total),
                    disk_size_raw: total,
                    disk_usage_percentage: pct,
                    disk_use: format_bytes(used),
                    disk_use_raw: used,
                };
            }
        }
    }

    ServerStorageResponseDto {
        disk_available: "0 B".to_string(),
        disk_available_raw: 0,
        disk_size: "0 B".to_string(),
        disk_size_raw: 0,
        disk_usage_percentage: 0.0,
        disk_use: "0 B".to_string(),
        disk_use_raw: 0,
    }
}

fn format_bytes(bytes: i64) -> String {
    const UNITS: &[&str] = &["B", "KiB", "MiB", "GiB", "TiB", "PiB"];
    let mut val = bytes.max(0) as f64;
    let mut idx = 0;
    while val >= 1024.0 && idx + 1 < UNITS.len() {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{} B", bytes.max(0))
    } else {
        format!("{val:.1} {}", UNITS[idx])
    }
}

#[utoipa::path(
    get,
    path = "/server/statistics",
    tag = "Server",
    responses((status = 200, body = ServerStatsResponseDto))
)]
pub async fn server_statistics(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<ServerStatsResponseDto>> {
    require_permission(&principal, Permission::ServerStatistics)?;
    let rows = sqlx::query(
        "SELECT u.id AS user_id, u.name AS user_name, u.quota_size_in_bytes,
                COUNT(a.id) FILTER (WHERE a.type = 'IMAGE') AS photos,
                COUNT(a.id) FILTER (WHERE a.type = 'VIDEO') AS videos,
                COALESCE(SUM(a.file_size_in_bytes) FILTER (WHERE a.type = 'IMAGE'), 0)::bigint AS usage_photos,
                COALESCE(SUM(a.file_size_in_bytes) FILTER (WHERE a.type = 'VIDEO'), 0)::bigint AS usage_videos,
                COALESCE(SUM(a.file_size_in_bytes), 0)::bigint AS total_usage
           FROM users u
           LEFT JOIN assets a
             ON a.owner_id = u.id AND a.status <> 'deleted' AND a.deleted_at IS NULL
          WHERE u.deleted_at IS NULL
          GROUP BY u.id, u.name, u.quota_size_in_bytes
          ORDER BY u.created_at ASC",
    )
    .fetch_all(state.db.pool())
    .await?;

    let mut photos = 0i64;
    let mut videos = 0i64;
    let mut usage = 0i64;
    let mut usage_photos = 0i64;
    let mut usage_videos = 0i64;
    let mut usage_by_user = Vec::with_capacity(rows.len());

    for r in rows {
        let p: i64 = r.get("photos");
        let v: i64 = r.get("videos");
        let up: i64 = r.get("usage_photos");
        let uv: i64 = r.get("usage_videos");
        let ut: i64 = r.get("total_usage");
        photos += p;
        videos += v;
        usage += ut;
        usage_photos += up;
        usage_videos += uv;
        usage_by_user.push(UsageByUserDto {
            user_id: UserId::from_uuid(r.get("user_id")),
            user_name: r.get("user_name"),
            photos: p,
            videos: v,
            usage: ut,
            usage_photos: up,
            usage_videos: uv,
            quota_size_in_bytes: r.get("quota_size_in_bytes"),
        });
    }

    Ok(Json(ServerStatsResponseDto {
        photos,
        videos,
        usage,
        usage_photos,
        usage_videos,
        usage_by_user,
    }))
}

#[utoipa::path(
    get,
    path = "/server/license",
    tag = "Server",
    responses((status = 200, body = LicenseResponseDto), (status = 404))
)]
pub async fn get_server_license(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<LicenseResponseDto>> {
    require_permission(&principal, Permission::ServerLicenseRead)?;
    let val = load_metadata_json(&state, SERVER_LICENSE_KEY)
        .await?
        .ok_or_else(|| ApiError::NotFound("server license not configured".into()))?;
    let dto: LicenseResponseDto = serde_json::from_value(val)
        .map_err(|e| ApiError::Internal(format!("corrupt server license metadata: {e}")))?;
    Ok(Json(dto))
}

fn validate_license_key(key: &str) -> Result<(), ApiError> {
    let parts: Vec<&str> = key.split('-').collect();
    if parts.len() != 9
        || (parts[0] != "IMSV" && parts[0] != "IMCL")
        || !parts[1..]
            .iter()
            .all(|seg| seg.len() == 4 && seg.bytes().all(|b| b.is_ascii_alphanumeric()))
    {
        return Err(ApiError::BadRequest(
            "invalid licenseKey format (expected IM(SV|CL)(-XXXX){8})".into(),
        ));
    }
    Ok(())
}

#[utoipa::path(
    put,
    path = "/server/license",
    tag = "Server",
    request_body = LicenseKeyDto,
    responses((status = 200, body = LicenseResponseDto))
)]
pub async fn set_server_license(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<LicenseKeyDto>,
) -> HttpResult<Json<LicenseResponseDto>> {
    require_permission(&principal, Permission::ServerLicenseUpdate)?;
    validate_license_key(&body.license_key)?;
    if body.activation_key.trim().is_empty() {
        return Err(ApiError::BadRequest("activationKey must not be empty".into()).into());
    }
    let dto = LicenseResponseDto {
        activated_at: state.now(),
        activation_key: body.activation_key,
        license_key: body.license_key,
    };
    let val = serde_json::to_value(&dto)
        .map_err(|e| ApiError::Internal(format!("serialize server license: {e}")))?;
    save_metadata_json(&state, SERVER_LICENSE_KEY, &val).await?;
    Ok(Json(dto))
}

#[utoipa::path(
    delete,
    path = "/server/license",
    tag = "Server",
    responses((status = 204))
)]
pub async fn delete_server_license(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::ServerLicenseDelete)?;
    sqlx::query("DELETE FROM system_metadata WHERE key = $1")
        .bind(SERVER_LICENSE_KEY)
        .execute(state.db.pool())
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

// ---------- Layered Config + System Config + System Metadata Routes ----------

#[utoipa::path(
    get,
    path = "/public/config",
    tag = "Config",
    responses((status = 200, body = PublicConfigDto))
)]
pub async fn get_public_config(State(state): State<AppState>) -> HttpResult<Json<PublicConfigDto>> {
    let sys = effective_system_config(&state).await?;
    Ok(Json(PublicConfigDto::from(&sys)))
}

#[utoipa::path(
    get,
    path = "/public/config/defaults",
    tag = "Config",
    responses((status = 200, body = PublicConfigDto))
)]
pub async fn get_public_config_defaults() -> Json<PublicConfigDto> {
    Json(PublicConfigDto::from(&SystemConfigDto::default()))
}

#[utoipa::path(
    get,
    path = "/config",
    tag = "Config",
    responses((status = 200, body = UserConfigDto))
)]
pub async fn get_user_config(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<UserConfigDto>> {
    require_permission(&principal, Permission::UserConfigRead)?;
    let sys = effective_system_config(&state).await?;
    Ok(Json(UserConfigDto::from(&sys)))
}

#[utoipa::path(
    get,
    path = "/config/defaults",
    tag = "Config",
    responses((status = 200, body = UserConfigDto))
)]
pub async fn get_user_config_defaults(
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<UserConfigDto>> {
    require_permission(&principal, Permission::UserConfigRead)?;
    Ok(Json(UserConfigDto::from(&SystemConfigDto::default())))
}

#[utoipa::path(
    get,
    path = "/admin/config",
    tag = "Config",
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn get_admin_config(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::AdminConfigRead)?;
    let cfg = effective_system_config(&state).await?;
    Ok(Json(cfg))
}

#[utoipa::path(
    put,
    path = "/admin/config",
    tag = "Config",
    request_body = AdminConfigUpdateDto,
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn update_admin_config(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<AdminConfigUpdateDto>,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::AdminConfigUpdate)?;
    let current = effective_system_config(&state).await?;
    let next = body.apply_to(current);
    let saved = persist_system_config(&state, next).await?;
    Ok(Json(saved))
}

#[utoipa::path(
    get,
    path = "/admin/config/defaults",
    tag = "Config",
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn get_admin_config_defaults(
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::AdminConfigRead)?;
    Ok(Json(SystemConfigDto::default()))
}

#[utoipa::path(
    get,
    path = "/admin/config/storage-template",
    tag = "Config",
    responses((status = 200, body = StorageTemplateConfigResponseDto))
)]
pub async fn get_admin_storage_template(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<StorageTemplateConfigResponseDto>> {
    require_permission(&principal, Permission::AdminConfigRead)?;
    let cfg = effective_system_config(&state).await?;
    Ok(Json(StorageTemplateConfigResponseDto {
        enabled: cfg.storage_template.enabled,
        hash_verification_enabled: cfg.storage_template.hash_verification_enabled,
        template: cfg.storage_template.template,
        options: storage_template_options()
            .into_iter()
            .map(String::from)
            .collect(),
    }))
}

#[utoipa::path(
    post,
    path = "/admin/config/storage-template/preview",
    tag = "Config",
    request_body = StorageTemplatePreviewRequestDto,
    responses((status = 200, body = StorageTemplatePreviewResponseDto))
)]
pub async fn preview_admin_storage_template(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<StorageTemplatePreviewRequestDto>,
) -> HttpResult<Json<StorageTemplatePreviewResponseDto>> {
    require_permission(&principal, Permission::AdminConfigRead)?;
    let date = body.date.unwrap_or_else(|| state.now());
    let filename = body.filename.as_deref().unwrap_or("IMG_0001");
    let ext = body.ext.as_deref().unwrap_or("jpg");
    let filetype = body.filetype.as_deref().unwrap_or("IMG");
    let filetype_full = body.filetypefull.as_deref().unwrap_or("IMAGE");
    let asset_id = body
        .asset_id
        .as_deref()
        .unwrap_or("01900000-0000-7000-8000-000000000001");

    let ctx = TemplateContext {
        date,
        filename,
        ext,
        filetype,
        filetype_full,
        asset_id,
        album: body.album.as_deref(),
    };
    let path = render_storage_template(&body.template, &ctx)?;
    Ok(Json(StorageTemplatePreviewResponseDto { path }))
}

#[utoipa::path(
    get,
    path = "/system-config",
    tag = "System Config",
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn get_system_config(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::SystemConfigRead)?;
    let cfg = effective_system_config(&state).await?;
    Ok(Json(cfg))
}

#[utoipa::path(
    put,
    path = "/system-config",
    tag = "System Config",
    request_body = AdminConfigUpdateDto,
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn update_system_config(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<AdminConfigUpdateDto>,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::SystemConfigUpdate)?;
    let current = effective_system_config(&state).await?;
    let next = body.apply_to(current);
    let saved = persist_system_config(&state, next).await?;
    Ok(Json(saved))
}

#[utoipa::path(
    get,
    path = "/system-config/defaults",
    tag = "System Config",
    responses((status = 200, body = SystemConfigDto))
)]
pub async fn get_system_config_defaults(
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<SystemConfigDto>> {
    require_permission(&principal, Permission::SystemConfigRead)?;
    Ok(Json(SystemConfigDto::default()))
}

#[utoipa::path(
    get,
    path = "/system-config/storage-template-options",
    tag = "System Config",
    responses((status = 200, body = SystemConfigTemplateStorageOptionDto))
)]
pub async fn get_system_config_storage_template_options(
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<SystemConfigTemplateStorageOptionDto>> {
    require_permission(&principal, Permission::SystemConfigRead)?;
    Ok(Json(SystemConfigTemplateStorageOptionDto {
        day_options: vec!["{{dd}}".into(), "{{d}}".into()],
        hour_options: vec!["{{HH}}".into()],
        minute_options: vec!["{{mm}}".into()],
        month_options: vec!["{{MM}}".into(), "{{M}}".into()],
        preset_options: vec![
            "{{y}}/{{y}}-{{MM}}-{{dd}}/{{filename}}".into(),
            "{{y}}/{{MM}}/{{album}}/{{filename}}".into(),
        ],
        second_options: vec!["{{ss}}".into()],
        week_options: vec![],
        year_options: vec!["{{y}}".into(), "{{yy}}".into()],
        template_variables: storage_template_options()
            .into_iter()
            .map(String::from)
            .collect(),
    }))
}

#[utoipa::path(
    get,
    path = "/system-metadata/admin-onboarding",
    tag = "System Metadata",
    responses((status = 200, body = AdminOnboardingDto))
)]
pub async fn get_admin_onboarding(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<AdminOnboardingDto>> {
    require_permission(&principal, Permission::SystemMetadataRead)?;
    let is_onboarded = load_metadata_json(&state, ADMIN_ONBOARDING_KEY)
        .await?
        .and_then(|v| v.get("isOnboarded").and_then(|b| b.as_bool()))
        .unwrap_or(false);
    Ok(Json(AdminOnboardingDto { is_onboarded }))
}

#[utoipa::path(
    post,
    path = "/system-metadata/admin-onboarding",
    tag = "System Metadata",
    request_body = AdminOnboardingDto,
    responses((status = 204))
)]
pub async fn set_admin_onboarding(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<AdminOnboardingDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::SystemMetadataUpdate)?;
    let val = serde_json::json!({
        "isOnboarded": body.is_onboarded,
        "updatedAt": Utc::now(),
    });
    save_metadata_json(&state, ADMIN_ONBOARDING_KEY, &val).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/system-metadata/reverse-geocoding-state",
    tag = "System Metadata",
    responses((status = 200, body = ReverseGeocodingStateResponseDto))
)]
pub async fn get_reverse_geocoding_state(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<ReverseGeocodingStateResponseDto>> {
    require_permission(&principal, Permission::SystemMetadataRead)?;
    let row = sqlx::query(
        "SELECT name, imported_at FROM geo_datasets ORDER BY imported_at DESC LIMIT 1",
    )
    .fetch_optional(state.db.pool())
    .await?;

    if let Some(r) = row {
        let name: String = r.get("name");
        let ts: chrono::DateTime<Utc> = r.get("imported_at");
        return Ok(Json(ReverseGeocodingStateResponseDto {
            last_import_file_name: Some(name),
            last_update: Some(ts.to_rfc3339()),
        }));
    }

    if let Some(val) = load_metadata_json(&state, REVERSE_GEOCODING_KEY).await? {
        return Ok(Json(ReverseGeocodingStateResponseDto {
            last_import_file_name: val
                .get("lastImportFileName")
                .and_then(|v| v.as_str())
                .map(String::from),
            last_update: val
                .get("lastUpdate")
                .and_then(|v| v.as_str())
                .map(String::from),
        }));
    }

    Ok(Json(ReverseGeocodingStateResponseDto {
        last_import_file_name: None,
        last_update: None,
    }))
}

async fn read_version_check_state(state: &AppState) -> Result<VersionCheckStateResponseDto, ApiError> {
    if let Some(val) = load_metadata_json(state, VERSION_CHECK_KEY).await? {
        return Ok(VersionCheckStateResponseDto {
            checked_at: val
                .get("checkedAt")
                .and_then(|v| v.as_str())
                .map(String::from),
            release_version: val
                .get("releaseVersion")
                .and_then(|v| v.as_str())
                .map(String::from),
        });
    }
    Ok(VersionCheckStateResponseDto {
        checked_at: None,
        release_version: Some("v3.4.2".to_string()),
    })
}

#[utoipa::path(
    get,
    path = "/system-metadata/version-check-state",
    tag = "System Metadata",
    responses((status = 200, body = VersionCheckStateResponseDto))
)]
pub async fn get_version_check_state(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<VersionCheckStateResponseDto>> {
    require_permission(&principal, Permission::SystemMetadataRead)?;
    let dto = read_version_check_state(&state).await?;
    Ok(Json(dto))
}
