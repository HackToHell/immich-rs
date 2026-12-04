use chrono::{DateTime, Datelike, Timelike, Utc};
use immich_core::{ApiError, ApiResult, TimeoutPolicy, TranscodeHwAccel, TranscodePolicy, VideoCodec};
use regex::Regex;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::sync::{Arc, OnceLock};
use tokio::sync::RwLock;
use utoipa::ToSchema;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String,
    pub region: String,
    pub endpoint: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
    pub prefix: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RateLimitConfig {
    pub login_per_minute: u32,
    pub pin_unlock_per_minute: u32,
    pub shared_link_auth_per_minute: u32,
    pub shared_link_max_open_uploads: i64,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            login_per_minute: 20,
            pin_unlock_per_minute: 5,
            shared_link_auth_per_minute: 15,
            shared_link_max_open_uploads: 20,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OverlayConfig {
    /// Read-only PostgreSQL URL for an existing legacy Immich instance (`IMMICH_LEGACY_DATABASE_URL`).
    /// When set, `immich-rs` runs in Strangler-Fig overlay mode mirroring legacy users/sessions/assets
    /// without ever writing to the legacy database or legacy storage disk.
    pub legacy_database_url: Option<String>,
    /// Local read-only mount point of the legacy Immich upload/library storage (`:ro`).
    pub legacy_ro_mount: PathBuf,
    /// Path prefix stored inside legacy Immich `asset."originalPath"` (e.g. `/data` or `upload`).
    pub legacy_media_prefix: String,
    /// Background incremental mirror polling interval in seconds.
    pub poll_interval_secs: u64,
    /// Guard ensuring `immich-rs` never mutates or deletes files under `legacy_ro_mount`.
    pub readonly_legacy_storage: bool,
    /// Seed existing legacy albums into `immich-rs` on initial bootstrap (non-destructive).
    pub import_legacy_albums: bool,
}

impl Default for OverlayConfig {
    fn default() -> Self {
        Self {
            legacy_database_url: None,
            legacy_ro_mount: PathBuf::from("/mnt/legacy-immich"),
            legacy_media_prefix: "/data".to_string(),
            poll_interval_secs: 2,
            readonly_legacy_storage: true,
            import_legacy_albums: true,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppConfig {
    pub database_url: String,
    pub bind_addr: String,
    pub media_location: PathBuf,
    pub s3: Option<S3Config>,
    pub ml_urls: Vec<String>,
    pub public_url: String,
    pub log_level: String,
    pub log_format: String,
    pub timeouts: TimeoutPolicy,
    pub rate_limits: RateLimitConfig,
    pub max_concurrent_transcodes: usize,
    pub max_per_user_transcodes: usize,
    pub enable_workers: bool,
    #[serde(default)]
    pub overlay: OverlayConfig,
}

impl Default for AppConfig {
    fn default() -> Self {
        Self {
            database_url: "postgres://immich:immich@127.0.0.1:55432/immich".to_string(),
            bind_addr: "0.0.0.0:2283".to_string(),
            media_location: PathBuf::from("./data/library"),
            s3: None,
            ml_urls: vec!["http://127.0.0.1:3003".to_string()],
            public_url: "http://localhost:2283".to_string(),
            log_level: "info".to_string(),
            log_format: "console".to_string(),
            timeouts: TimeoutPolicy::default(),
            rate_limits: RateLimitConfig::default(),
            max_concurrent_transcodes: 4,
            max_per_user_transcodes: 2,
            enable_workers: true,
            overlay: OverlayConfig::default(),
        }
    }
}

impl AppConfig {
    pub fn from_env() -> Self {
        let mut cfg = Self::default();
        if let Ok(v) = std::env::var("DATABASE_URL") { cfg.database_url = v; }
        if let Ok(v) = std::env::var("IMMICH_BIND_ADDR") { cfg.bind_addr = v; }
        if let Ok(v) = std::env::var("IMMICH_MEDIA_LOCATION") { cfg.media_location = PathBuf::from(v); }
        if let Ok(v) = std::env::var("IMMICH_PUBLIC_URL") { cfg.public_url = v; }
        if let Ok(v) = std::env::var("IMMICH_ML_URL") {
            cfg.ml_urls = v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect();
        }
        if let Ok(v) = std::env::var("IMMICH_LOG_LEVEL") { cfg.log_level = v; }
        if let Ok(v) = std::env::var("IMMICH_LOG_FORMAT") { cfg.log_format = v; }
        if let Ok(v) = std::env::var("IMMICH_ENABLE_WORKERS") {
            cfg.enable_workers = v != "0" && !v.eq_ignore_ascii_case("false");
        }
        if let Ok(v) = std::env::var("IMMICH_LEGACY_DATABASE_URL")
            && !v.trim().is_empty()
        {
            cfg.overlay.legacy_database_url = Some(v);
        }
        if let Ok(v) = std::env::var("IMMICH_LEGACY_RO_MOUNT")
            && !v.trim().is_empty()
        {
            cfg.overlay.legacy_ro_mount = PathBuf::from(v);
        }
        if let Ok(v) = std::env::var("IMMICH_LEGACY_MEDIA_PREFIX")
            && !v.trim().is_empty()
        {
            cfg.overlay.legacy_media_prefix = v;
        }
        if let Ok(v) = std::env::var("IMMICH_OVERLAY_POLL_SECS")
            && let Ok(secs) = v.parse::<u64>()
        {
            cfg.overlay.poll_interval_secs = secs.max(1);
        }
        if let Ok(v) = std::env::var("IMMICH_OVERLAY_READONLY_STORAGE") {
            cfg.overlay.readonly_legacy_storage = v != "0" && !v.eq_ignore_ascii_case("false");
        }
        if let Ok(v) = std::env::var("IMMICH_OVERLAY_IMPORT_ALBUMS") {
            cfg.overlay.import_legacy_albums = v != "0" && !v.eq_ignore_ascii_case("false");
        }
        cfg
    }

    pub fn from_yaml_file(path: &Path) -> ApiResult<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| ApiError::Internal(format!("failed to read config {}: {e}", path.display())))?;
        serde_yaml_ng::from_str(&content)
            .map_err(|e| ApiError::BadRequest(format!("invalid yaml config: {e}")))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigStorageTemplateDto {
    pub enabled: bool,
    pub hash_verification_enabled: bool,
    pub template: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigTrashDto {
    pub enabled: bool,
    pub days: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigOAuthDto {
    pub enabled: bool,
    pub issuer_url: String,
    pub client_id: String,
    pub client_secret: String,
    pub scope: String,
    pub button_text: String,
    pub auto_register: bool,
    pub auto_launch: bool,
    pub mobile_override_enabled: bool,
    pub mobile_redirect_uri: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigPasswordLoginDto {
    pub enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigMachineLearningDto {
    pub enabled: bool,
    pub urls: Vec<String>,
    pub clip_enabled: bool,
    pub clip_model_name: String,
    pub facial_recognition_enabled: bool,
    pub facial_recognition_model_name: String,
    pub facial_recognition_min_score: f32,
    pub facial_recognition_max_distance: f32,
    pub facial_recognition_min_faces: u32,
    pub ocr_enabled: bool,
    pub ocr_min_detection_score: f32,
    pub ocr_min_recognition_score: f32,
    pub duplicate_detection_enabled: bool,
    pub duplicate_detection_max_distance: f32,
    pub vlm_caption_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigFfmpegDto {
    pub crf: u8,
    pub threads: u8,
    pub preset: String,
    pub target_video_codec: VideoCodec,
    pub target_resolution: String,
    pub max_bitrate: String,
    pub transcode: TranscodePolicy,
    pub accel: TranscodeHwAccel,
    pub hls_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigServerDto {
    pub external_domain: String,
    pub login_page_message: String,
    pub public_users: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigReverseGeocodingDto {
    pub enabled: bool,
    pub house_numbers_enabled: bool,
    pub pois_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigBackupDto {
    pub enabled: bool,
    pub cron_expression: String,
    pub keep_last_amount: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigNotificationsDto {
    pub smtp_enabled: bool,
    pub smtp_host: String,
    pub smtp_port: u16,
    pub smtp_username: String,
    pub smtp_password: String,
    pub smtp_from: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigDto {
    pub storage_template: SystemConfigStorageTemplateDto,
    pub trash: SystemConfigTrashDto,
    pub oauth: SystemConfigOAuthDto,
    pub password_login: SystemConfigPasswordLoginDto,
    pub machine_learning: SystemConfigMachineLearningDto,
    pub ffmpeg: SystemConfigFfmpegDto,
    pub server: SystemConfigServerDto,
    pub reverse_geocoding: SystemConfigReverseGeocodingDto,
    pub backup: SystemConfigBackupDto,
    pub notifications: SystemConfigNotificationsDto,
    pub map_enabled: bool,
    pub custom_css: String,
}

impl Default for SystemConfigDto {
    fn default() -> Self {
        Self {
            storage_template: SystemConfigStorageTemplateDto {
                enabled: false,
                hash_verification_enabled: true,
                template: "{{y}}/{{y}}-{{MM}}-{{dd}}/{{filename}}".to_string(),
            },
            trash: SystemConfigTrashDto { enabled: true, days: 30 },
            oauth: SystemConfigOAuthDto {
                enabled: false,
                issuer_url: String::new(),
                client_id: String::new(),
                client_secret: String::new(),
                scope: "openid email profile".to_string(),
                button_text: "Login with OAuth".to_string(),
                auto_register: true,
                auto_launch: false,
                mobile_override_enabled: false,
                mobile_redirect_uri: String::new(),
            },
            password_login: SystemConfigPasswordLoginDto { enabled: true },
            machine_learning: SystemConfigMachineLearningDto {
                enabled: true,
                urls: vec!["http://127.0.0.1:3003".to_string()],
                clip_enabled: true,
                clip_model_name: "ViT-B-32__openai".to_string(),
                facial_recognition_enabled: true,
                facial_recognition_model_name: "buffalo_l".to_string(),
                facial_recognition_min_score: 0.7,
                facial_recognition_max_distance: 0.5,
                facial_recognition_min_faces: 3,
                ocr_enabled: true,
                ocr_min_detection_score: 0.5,
                ocr_min_recognition_score: 0.8,
                duplicate_detection_enabled: true,
                duplicate_detection_max_distance: 0.01,
                vlm_caption_enabled: true,
            },
            ffmpeg: SystemConfigFfmpegDto {
                crf: 23,
                threads: 0,
                preset: "ultrafast".to_string(),
                target_video_codec: VideoCodec::H264,
                target_resolution: "720".to_string(),
                max_bitrate: "0".to_string(),
                transcode: TranscodePolicy::Required,
                accel: TranscodeHwAccel::Disabled,
                hls_enabled: true,
            },
            server: SystemConfigServerDto {
                external_domain: String::new(),
                login_page_message: String::new(),
                public_users: true,
            },
            reverse_geocoding: SystemConfigReverseGeocodingDto {
                enabled: true,
                house_numbers_enabled: true,
                pois_enabled: true,
            },
            backup: SystemConfigBackupDto {
                enabled: true,
                cron_expression: "0 0 2 * * *".to_string(),
                keep_last_amount: 14,
            },
            notifications: SystemConfigNotificationsDto {
                smtp_enabled: false,
                smtp_host: String::new(),
                smtp_port: 587,
                smtp_username: String::new(),
                smtp_password: String::new(),
                smtp_from: String::new(),
            },
            map_enabled: true,
            custom_css: String::new(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PublicConfigDto {
    pub login_page_message: String,
    pub oauth_enabled: bool,
    pub oauth_button_text: String,
    pub oauth_auto_launch: bool,
    pub password_login_enabled: bool,
    pub public_users: bool,
    pub map_enabled: bool,
    pub trash_days: u32,
    pub custom_css: String,
}

impl From<&SystemConfigDto> for PublicConfigDto {
    fn from(c: &SystemConfigDto) -> Self {
        Self {
            login_page_message: c.server.login_page_message.clone(),
            oauth_enabled: c.oauth.enabled,
            oauth_button_text: c.oauth.button_text.clone(),
            oauth_auto_launch: c.oauth.auto_launch,
            password_login_enabled: c.password_login.enabled,
            public_users: c.server.public_users,
            map_enabled: c.map_enabled,
            trash_days: c.trash.days,
            custom_css: c.custom_css.clone(),
        }
    }
}

#[derive(Clone)]
pub struct ConfigHandle {
    pub app: Arc<AppConfig>,
    system: Arc<RwLock<SystemConfigDto>>,
}

impl ConfigHandle {
    pub fn new(app: AppConfig, system: SystemConfigDto) -> Self {
        Self {
            app: Arc::new(app),
            system: Arc::new(RwLock::new(system)),
        }
    }

    pub async fn system(&self) -> SystemConfigDto {
        self.system.read().await.clone()
    }

    pub async fn public_config(&self) -> PublicConfigDto {
        let guard = self.system.read().await;
        PublicConfigDto::from(&*guard)
    }

    pub async fn update_system(&self, next: SystemConfigDto) {
        let mut guard = self.system.write().await;
        *guard = next;
    }
}

/// Immich Storage Template Engine with strict path-traversal sanitization.
pub struct TemplateContext<'a> {
    pub date: DateTime<Utc>,
    pub filename: &'a str,
    pub ext: &'a str,
    pub filetype: &'a str,
    pub filetype_full: &'a str,
    pub asset_id: &'a str,
    pub album: Option<&'a str>,
}

pub fn render_storage_template(template: &str, ctx: &TemplateContext<'_>) -> ApiResult<String> {
    static VAR_RE: OnceLock<Regex> = OnceLock::new();
    let re = VAR_RE.get_or_init(|| Regex::new(r"\{\{\s*([a-zA-Z0-9_]+)\s*\}\}").expect("valid regex"));

    let mut out = re
        .replace_all(template, |caps: &regex::Captures<'_>| {
            match &caps[1] {
                "y" => format!("{:04}", ctx.date.year()),
                "yy" => format!("{:02}", ctx.date.year() % 100),
                "MM" => format!("{:02}", ctx.date.month()),
                "M" => format!("{}", ctx.date.month()),
                "dd" => format!("{:02}", ctx.date.day()),
                "d" => format!("{}", ctx.date.day()),
                "HH" => format!("{:02}", ctx.date.hour()),
                "mm" => format!("{:02}", ctx.date.minute()),
                "ss" => format!("{:02}", ctx.date.second()),
                "filename" => sanitize_segment(ctx.filename),
                "ext" => sanitize_segment(ctx.ext),
                "filetype" => sanitize_segment(ctx.filetype),
                "filetypefull" => sanitize_segment(ctx.filetype_full),
                "assetId" => sanitize_segment(ctx.asset_id),
                "album" => sanitize_segment(ctx.album.unwrap_or("No Album")),
                unknown => sanitize_segment(unknown),
            }
        })
        .into_owned();

    // Normalize slashes and verify zero traversal
    let parts: Vec<String> = out
        .split('/')
        .map(str::trim)
        .filter(|s| !s.is_empty() && *s != "." && *s != "..")
        .map(sanitize_segment)
        .collect();
    if parts.is_empty() {
        return Err(ApiError::BadRequest("storage template rendered empty path".into()));
    }
    out = parts.join("/");
    if !ctx.ext.is_empty() && !out.ends_with(&format!(".{}", ctx.ext)) {
        out.push('.');
        out.push_str(&sanitize_segment(ctx.ext));
    }
    Ok(out)
}

fn sanitize_segment(s: &str) -> String {
    s.chars()
        .map(|c| match c {
            '/' | '\\' | '\0' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect::<String>()
        .trim_matches('.')
        .to_string()
}

pub fn storage_template_options() -> Vec<&'static str> {
    vec![
        "{{y}}", "{{yy}}", "{{MM}}", "{{M}}", "{{dd}}", "{{d}}",
        "{{HH}}", "{{mm}}", "{{ss}}", "{{filename}}", "{{ext}}",
        "{{filetype}}", "{{filetypefull}}", "{{assetId}}", "{{album}}",
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_safe_template_without_traversal() {
        let ctx = TemplateContext {
            date: DateTime::parse_from_rfc3339("2026-12-02T14:05:09Z").unwrap().with_timezone(&Utc),
            filename: "../secret:photo",
            ext: "jpg",
            filetype: "IMG",
            filetype_full: "IMAGE",
            asset_id: "01900000-0000-7000-8000-000000000001",
            album: Some("Trip / 2026"),
        };
        let rendered = render_storage_template("{{y}}/{{MM}}/{{album}}/{{filename}}", &ctx).unwrap();
        assert!(!rendered.contains(".."));
        assert!(rendered.starts_with("2026/12/Trip _ 2026/"));
        assert!(rendered.ends_with(".jpg"));
    }
}
