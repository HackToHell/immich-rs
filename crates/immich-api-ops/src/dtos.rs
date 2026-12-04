use chrono::{DateTime, Utc};
use immich_config::{
    SystemConfigBackupDto, SystemConfigDto, SystemConfigFfmpegDto,
    SystemConfigMachineLearningDto, SystemConfigNotificationsDto, SystemConfigOAuthDto,
    SystemConfigPasswordLoginDto, SystemConfigReverseGeocodingDto, SystemConfigServerDto,
    SystemConfigStorageTemplateDto, SystemConfigTrashDto,
};
use immich_core::{
    AssetFileId, AssetId, IntegrityReportType, JobId, NotificationId, NotificationLevel,
    NotificationType, PluginId, SyncEntityType, SyncRequestType, UserId, WorkflowId,
    WorkflowResult,
};
use immich_db::{JobRecordDto, QueueStatsDto};
use immich_storage::{IntegrityReportDto, IntegritySummary};
use immich_sync::{
    DatabaseBackupDto, DatabaseBackupListResponseDto, MaintenanceAction,
    MaintenanceDetectInstallResponseDto, MaintenanceDetectInstallStorageFolderDto,
    MaintenanceStatusResponseDto, SetMaintenanceModeDto,
};
use immich_workflow::{
    CreateWorkflowInput, EmailPreviewDto, NotificationDto, PluginDto, PluginMethodDto,
    PluginTemplateDto, RegisterPluginInput, RegisterPluginMethodInput, RenderedEmail,
    UpdateWorkflowInput, WorkflowDto, WorkflowLogDto, WorkflowShareExportDto,
    WorkflowShareExportStepDto, WorkflowStepDto, WorkflowStepInput, WorkflowTriggerInfo,
};
use serde::{Deserialize, Deserializer, Serialize};
use utoipa::{IntoParams, ToSchema};
use uuid::Uuid;

// ---------- Helpers ----------

pub fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

fn deserialize_wasm_bytes<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum WasmInput {
        Bytes(Vec<u8>),
        Base64(String),
    }

    match WasmInput::deserialize(deserializer)? {
        WasmInput::Bytes(b) => Ok(b),
        WasmInput::Base64(s) => decode_base64_std(s.trim()).map_err(serde::de::Error::custom),
    }
}

fn decode_base64_std(input: &str) -> Result<Vec<u8>, &'static str> {
    let clean: Vec<u8> = input.bytes().filter(|b| !b.is_ascii_whitespace()).collect();
    if !clean.len().is_multiple_of(4) {
        return Err("invalid base64 length");
    }
    let mut out = Vec::with_capacity((clean.len() / 4) * 3);
    let (chunks, _) = clean.as_chunks::<4>();
    for chunk in chunks {
        let mut vals = [0u8; 4];
        let mut pad = 0usize;
        for (i, &b) in chunk.iter().enumerate() {
            if b == b'=' {
                if i < 2 {
                    return Err("invalid base64 padding");
                }
                pad += 1;
                vals[i] = 0;
            } else if pad > 0 {
                return Err("non-trailing base64 padding");
            } else {
                vals[i] = match b {
                    b'A'..=b'Z' => b - b'A',
                    b'a'..=b'z' => b - b'a' + 26,
                    b'0'..=b'9' => b - b'0' + 52,
                    b'+' => 62,
                    b'/' => 63,
                    _ => return Err("invalid base64 character"),
                };
            }
        }
        out.push((vals[0] << 2) | (vals[1] >> 4));
        if pad < 2 {
            out.push((vals[1] << 4) | (vals[2] >> 2));
        }
        if pad < 1 {
            out.push((vals[2] << 6) | vals[3]);
        }
    }
    Ok(out)
}

// ---------- Workflows ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowTriggerApiDto {
    pub trigger: String,
    pub description: String,
}

impl From<WorkflowTriggerInfo> for WorkflowTriggerApiDto {
    fn from(v: WorkflowTriggerInfo) -> Self {
        Self {
            trigger: v.trigger,
            description: v.description,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStepApiDto {
    pub id: Uuid,
    pub workflow_id: WorkflowId,
    pub plugin_method_id: Option<Uuid>,
    pub builtin_action: Option<String>,
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: i32,
}

impl From<WorkflowStepDto> for WorkflowStepApiDto {
    fn from(v: WorkflowStepDto) -> Self {
        Self {
            id: v.id,
            workflow_id: v.workflow_id,
            plugin_method_id: v.plugin_method_id,
            builtin_action: v.builtin_action,
            enabled: v.enabled,
            config: v.config,
            step_order: v.step_order,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowApiDto {
    pub id: WorkflowId,
    pub owner_id: UserId,
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub enabled: bool,
    pub logging: bool,
    pub steps: Vec<WorkflowStepApiDto>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<WorkflowDto> for WorkflowApiDto {
    fn from(v: WorkflowDto) -> Self {
        Self {
            id: v.id,
            owner_id: v.owner_id,
            trigger: v.trigger,
            name: v.name,
            description: v.description,
            enabled: v.enabled,
            logging: v.logging,
            steps: v.steps.into_iter().map(Into::into).collect(),
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowStepApiInput {
    pub plugin_method_id: Option<Uuid>,
    pub builtin_action: Option<String>,
    pub method: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: Option<i32>,
}

fn default_true() -> bool {
    true
}

impl From<WorkflowStepApiInput> for WorkflowStepInput {
    fn from(v: WorkflowStepApiInput) -> Self {
        let mut plugin_method_id = v.plugin_method_id;
        let mut builtin_action = v.builtin_action;
        if plugin_method_id.is_none()
            && builtin_action.is_none()
            && let Some(m) = v.method
        {
            if let Ok(uuid) = Uuid::parse_str(&m) {
                plugin_method_id = Some(uuid);
            } else {
                builtin_action = Some(m);
            }
        }
        Self {
            plugin_method_id,
            builtin_action,
            enabled: v.enabled,
            config: v.config,
            step_order: v.step_order,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowCreateApiDto {
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub logging: bool,
    #[serde(default)]
    pub steps: Vec<WorkflowStepApiInput>,
}

impl From<WorkflowCreateApiDto> for CreateWorkflowInput {
    fn from(v: WorkflowCreateApiDto) -> Self {
        Self {
            trigger: v.trigger,
            name: v.name,
            description: v.description,
            enabled: v.enabled,
            logging: v.logging,
            steps: v.steps.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowUpdateApiDto {
    pub trigger: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub enabled: Option<bool>,
    pub logging: Option<bool>,
    pub steps: Option<Vec<WorkflowStepApiInput>>,
}

impl From<WorkflowUpdateApiDto> for UpdateWorkflowInput {
    fn from(v: WorkflowUpdateApiDto) -> Self {
        Self {
            trigger: v.trigger,
            name: v.name,
            description: v.description,
            enabled: v.enabled,
            logging: v.logging,
            steps: v.steps.map(|s| s.into_iter().map(Into::into).collect()),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowListQuery {
    pub id: Option<WorkflowId>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub enabled: Option<bool>,
    pub logging: Option<bool>,
    pub trigger: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowLogsQuery {
    pub limit: Option<i64>,
    pub result: Option<WorkflowResult>,
    pub before: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowLogApiDto {
    pub id: Uuid,
    pub workflow_id: WorkflowId,
    pub workflow_step_id: Option<Uuid>,
    pub run_id: Uuid,
    pub trigger_data_id: Option<Uuid>,
    pub result: WorkflowResult,
    pub message: Option<String>,
    pub created_at: DateTime<Utc>,
}

impl From<WorkflowLogDto> for WorkflowLogApiDto {
    fn from(v: WorkflowLogDto) -> Self {
        Self {
            id: v.id,
            workflow_id: v.workflow_id,
            workflow_step_id: v.workflow_step_id,
            run_id: v.run_id,
            trigger_data_id: v.trigger_data_id,
            result: v.result,
            message: v.message,
            created_at: v.created_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowShareExportStepApiDto {
    pub plugin_name: Option<String>,
    pub plugin_method_name: Option<String>,
    pub builtin_action: Option<String>,
    pub enabled: bool,
    pub config: Option<serde_json::Value>,
    pub step_order: i32,
}

impl From<WorkflowShareExportStepDto> for WorkflowShareExportStepApiDto {
    fn from(v: WorkflowShareExportStepDto) -> Self {
        Self {
            plugin_name: v.plugin_name,
            plugin_method_name: v.plugin_method_name,
            builtin_action: v.builtin_action,
            enabled: v.enabled,
            config: v.config,
            step_order: v.step_order,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowShareExportApiDto {
    pub schema_version: u16,
    pub trigger: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub steps: Vec<WorkflowShareExportStepApiDto>,
}

impl From<WorkflowShareExportDto> for WorkflowShareExportApiDto {
    fn from(v: WorkflowShareExportDto) -> Self {
        Self {
            schema_version: v.schema_version,
            trigger: v.trigger,
            name: v.name,
            description: v.description,
            steps: v.steps.into_iter().map(Into::into).collect(),
        }
    }
}

// ---------- Plugins ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PluginMethodApiDto {
    pub id: Uuid,
    pub plugin_id: PluginId,
    pub name: String,
    pub title: String,
    pub description: String,
    pub types: Vec<String>,
    pub host_functions: bool,
    pub allowed_hosts: Vec<String>,
    pub schema: Option<serde_json::Value>,
    pub ui_hints: Vec<String>,
}

impl From<PluginMethodDto> for PluginMethodApiDto {
    fn from(v: PluginMethodDto) -> Self {
        Self {
            id: v.id,
            plugin_id: v.plugin_id,
            name: v.name,
            title: v.title,
            description: v.description,
            types: v.types,
            host_functions: v.host_functions,
            allowed_hosts: v.allowed_hosts,
            schema: v.schema,
            ui_hints: v.ui_hints,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PluginApiDto {
    pub id: PluginId,
    pub enabled: bool,
    pub name: String,
    pub version: String,
    pub title: String,
    pub description: String,
    pub author: String,
    pub sha256_hash: String,
    pub templates: serde_json::Value,
    pub methods: Vec<PluginMethodApiDto>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<PluginDto> for PluginApiDto {
    fn from(v: PluginDto) -> Self {
        Self {
            id: v.id,
            enabled: v.enabled,
            name: v.name,
            version: v.version,
            title: v.title,
            description: v.description,
            author: v.author,
            sha256_hash: v.sha256_hash,
            templates: v.templates,
            methods: v.methods.into_iter().map(Into::into).collect(),
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PluginTemplateApiDto {
    pub plugin_id: PluginId,
    pub plugin_name: String,
    pub plugin_title: String,
    pub template: serde_json::Value,
}

impl From<PluginTemplateDto> for PluginTemplateApiDto {
    fn from(v: PluginTemplateDto) -> Self {
        Self {
            plugin_id: v.plugin_id,
            plugin_name: v.plugin_name,
            plugin_title: v.plugin_title,
            template: v.template,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RegisterPluginMethodApiInput {
    pub name: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default = "default_method_types")]
    pub types: Vec<String>,
    #[serde(default)]
    pub host_functions: bool,
    #[serde(default)]
    pub allowed_hosts: Vec<String>,
    pub schema: Option<serde_json::Value>,
    #[serde(default)]
    pub ui_hints: Vec<String>,
}

fn default_method_types() -> Vec<String> {
    vec!["AssetV1".to_string()]
}

impl From<RegisterPluginMethodApiInput> for RegisterPluginMethodInput {
    fn from(v: RegisterPluginMethodApiInput) -> Self {
        Self {
            name: v.name,
            title: v.title,
            description: v.description,
            types: v.types,
            host_functions: v.host_functions,
            allowed_hosts: v.allowed_hosts,
            schema: v.schema,
            ui_hints: v.ui_hints,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RegisterPluginApiInput {
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub name: String,
    pub version: String,
    pub title: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub author: String,
    #[serde(deserialize_with = "deserialize_wasm_bytes", alias = "wasmBase64")]
    pub wasm_bytes: Vec<u8>,
    #[serde(default = "default_templates_json")]
    pub templates: serde_json::Value,
    #[serde(default)]
    pub methods: Vec<RegisterPluginMethodApiInput>,
}

fn default_templates_json() -> serde_json::Value {
    serde_json::Value::Array(Vec::new())
}

impl From<RegisterPluginApiInput> for RegisterPluginInput {
    fn from(v: RegisterPluginApiInput) -> Self {
        Self {
            enabled: v.enabled,
            name: v.name,
            version: v.version,
            title: v.title,
            description: v.description,
            author: v.author,
            wasm_bytes: v.wasm_bytes,
            templates: v.templates,
            methods: v.methods.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct PluginListQuery {
    pub id: Option<PluginId>,
    pub name: Option<String>,
    pub title: Option<String>,
    pub description: Option<String>,
    pub version: Option<String>,
    pub enabled: Option<bool>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct PluginMethodsQuery {
    pub plugin_id: Option<PluginId>,
    pub id: Option<Uuid>,
    pub name: Option<String>,
    pub title: Option<String>,
    pub description: Option<String>,
    #[serde(rename = "type")]
    pub method_type: Option<String>,
}

// ---------- Queues & Legacy Jobs ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueStatisticsApiDto {
    pub active: i64,
    pub completed: i64,
    pub delayed: i64,
    pub failed: i64,
    pub paused: i64,
    pub waiting: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueResponseApiDto {
    pub name: String,
    pub is_paused: bool,
    pub concurrency: i32,
    pub is_global_singleton: bool,
    pub statistics: QueueStatisticsApiDto,
}

impl From<QueueStatsDto> for QueueResponseApiDto {
    fn from(s: QueueStatsDto) -> Self {
        let paused = if s.is_paused { s.waiting } else { 0 };
        Self {
            name: s.name,
            is_paused: s.is_paused,
            concurrency: s.concurrency,
            is_global_singleton: s.is_global_singleton,
            statistics: QueueStatisticsApiDto {
                active: s.active,
                completed: s.completed,
                delayed: s.delayed,
                failed: s.failed,
                paused,
                waiting: s.waiting,
            },
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueUpdateApiDto {
    pub is_paused: Option<bool>,
    pub concurrency: Option<i32>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueDeleteApiDto {
    #[serde(default)]
    pub failed: bool,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct QueueJobsQuery {
    pub status: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueJobResponseApiDto {
    pub id: JobId,
    pub queue_name: String,
    pub name: String,
    pub status: String,
    pub attempts: i16,
    pub max_attempts: i16,
    pub last_error: Option<String>,
    pub run_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub timestamp: i64,
    pub data: serde_json::Value,
}

impl From<JobRecordDto> for QueueJobResponseApiDto {
    fn from(j: JobRecordDto) -> Self {
        let ts = j.created_at.timestamp_millis();
        Self {
            id: j.id,
            queue_name: j.queue_name,
            name: j.job_name,
            status: j.status,
            attempts: j.attempts,
            max_attempts: j.max_attempts,
            last_error: j.last_error,
            run_at: j.run_at,
            created_at: j.created_at,
            updated_at: j.updated_at,
            timestamp: ts,
            data: serde_json::json!({}),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RetryFailedResponseDto {
    pub retried: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueStatusLegacyApiDto {
    pub is_active: bool,
    pub is_paused: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueResponseLegacyApiDto {
    pub job_counts: QueueStatisticsApiDto,
    pub queue_status: QueueStatusLegacyApiDto,
}

impl From<QueueStatsDto> for QueueResponseLegacyApiDto {
    fn from(s: QueueStatsDto) -> Self {
        let paused = if s.is_paused { s.waiting } else { 0 };
        Self {
            job_counts: QueueStatisticsApiDto {
                active: s.active,
                completed: s.completed,
                delayed: s.delayed,
                failed: s.failed,
                paused,
                waiting: s.waiting,
            },
            queue_status: QueueStatusLegacyApiDto {
                is_active: s.active > 0,
                is_paused: s.is_paused,
            },
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueuesResponseLegacyApiDto {
    pub background_task: QueueResponseLegacyApiDto,
    pub backup_database: QueueResponseLegacyApiDto,
    pub duplicate_detection: QueueResponseLegacyApiDto,
    pub editor: QueueResponseLegacyApiDto,
    pub face_detection: QueueResponseLegacyApiDto,
    pub facial_recognition: QueueResponseLegacyApiDto,
    pub integrity_check: QueueResponseLegacyApiDto,
    pub library: QueueResponseLegacyApiDto,
    pub metadata_extraction: QueueResponseLegacyApiDto,
    pub migration: QueueResponseLegacyApiDto,
    pub notifications: QueueResponseLegacyApiDto,
    pub ocr: QueueResponseLegacyApiDto,
    pub search: QueueResponseLegacyApiDto,
    pub sidecar: QueueResponseLegacyApiDto,
    pub smart_search: QueueResponseLegacyApiDto,
    pub storage_template_migration: QueueResponseLegacyApiDto,
    pub thumbnail_generation: QueueResponseLegacyApiDto,
    pub video_conversion: QueueResponseLegacyApiDto,
    pub workflow: QueueResponseLegacyApiDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct JobCreateApiDto {
    pub name: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "kebab-case")]
pub enum LegacyQueueCommand {
    Start,
    Pause,
    Resume,
    Empty,
    ClearFailed,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct QueueCommandApiDto {
    pub command: LegacyQueueCommand,
    #[serde(default)]
    pub force: Option<bool>,
}

// ---------- Notifications ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationApiDto {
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

impl From<NotificationDto> for NotificationApiDto {
    fn from(v: NotificationDto) -> Self {
        Self {
            id: v.id,
            user_id: v.user_id,
            level: v.level,
            notification_type: v.notification_type,
            title: v.title,
            description: v.description,
            data: v.data,
            read_at: v.read_at,
            created_at: v.created_at,
            updated_at: v.updated_at,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct NotificationListQuery {
    pub id: Option<NotificationId>,
    pub level: Option<NotificationLevel>,
    #[serde(rename = "type")]
    pub notification_type: Option<NotificationType>,
    pub unread: Option<bool>,
    pub include_global: Option<bool>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationUpdateAllApiDto {
    pub ids: Vec<NotificationId>,
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<DateTime<Utc>>)]
    pub read_at: Option<Option<DateTime<Utc>>>,
    pub is_read: Option<bool>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationDeleteAllApiDto {
    pub ids: Vec<NotificationId>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationUpdateApiDto {
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<DateTime<Utc>>)]
    pub read_at: Option<Option<DateTime<Utc>>>,
    pub is_read: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationCreateApiDto {
    pub user_id: Option<UserId>,
    #[serde(default = "default_notification_level")]
    pub level: NotificationLevel,
    #[serde(default = "default_notification_type", rename = "type")]
    pub notification_type: NotificationType,
    pub title: String,
    pub description: Option<String>,
    pub data: Option<serde_json::Value>,
}

fn default_notification_level() -> NotificationLevel {
    NotificationLevel::Info
}

fn default_notification_type() -> NotificationType {
    NotificationType::SystemMessage
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct NotificationTemplateRenderInput {
    pub template: Option<String>,
    pub inviter_name: Option<String>,
    pub updater_name: Option<String>,
    pub album_name: Option<String>,
    pub album_url: Option<String>,
    pub asset_count: Option<usize>,
    pub user_name: Option<String>,
    pub email: Option<String>,
    pub server_url: Option<String>,
    pub temp_password: Option<String>,
    pub subject: Option<String>,
    pub heading: Option<String>,
    pub body_html: Option<String>,
    pub body_text: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TemplateResponseApiDto {
    pub name: String,
    pub html: String,
    pub subject: String,
    pub text: String,
}

impl From<(String, RenderedEmail)> for TemplateResponseApiDto {
    fn from((name, r): (String, RenderedEmail)) -> Self {
        Self {
            name,
            html: r.html,
            subject: r.subject,
            text: r.text,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct EmailPreviewApiDto {
    pub subject: String,
    pub html: String,
    pub text: String,
}

impl From<EmailPreviewDto> for EmailPreviewApiDto {
    fn from(v: EmailPreviewDto) -> Self {
        Self {
            subject: v.subject,
            html: v.html,
            text: v.text,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TestEmailRequestDto {
    pub to: Option<String>,
    pub enabled: Option<bool>,
    pub from: Option<String>,
    pub host: Option<String>,
    pub port: Option<u16>,
    pub username: Option<String>,
    pub password: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TestEmailResponseApiDto {
    pub message_id: String,
}

// ---------- Server & Config & Metadata ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerPingResponseDto {
    pub res: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerVersionResponseDto {
    pub major: u32,
    pub minor: u32,
    pub patch: u32,
    pub feature_level: u32,
    pub prerelease: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerVersionHistoryResponseDto {
    pub id: Uuid,
    pub version: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct VersionCheckStateResponseDto {
    pub checked_at: Option<String>,
    pub release_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerAboutResponseDto {
    pub version: String,
    pub version_url: String,
    pub licensed: bool,
    pub repository: String,
    pub repository_url: String,
    pub ffmpeg: String,
    pub exiftool: String,
    pub imagemagick: String,
    pub libvips: String,
    pub nodejs: String,
    pub source_ref: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerFeaturesDto {
    pub backups: bool,
    pub config_file: bool,
    pub duplicate_detection: bool,
    pub email: bool,
    pub facial_recognition: bool,
    pub import_faces: bool,
    pub map: bool,
    pub oauth: bool,
    pub oauth_auto_launch: bool,
    pub ocr: bool,
    pub password_login: bool,
    pub realtime_transcoding: bool,
    pub reverse_geocoding: bool,
    pub search: bool,
    pub sidecar: bool,
    pub smart_search: bool,
    pub trash: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerConfigDto {
    pub external_domain: String,
    pub is_initialized: bool,
    pub is_onboarded: bool,
    pub login_page_message: String,
    pub maintenance_mode: bool,
    pub map_dark_style_url: String,
    pub map_light_style_url: String,
    pub min_faces: u32,
    pub oauth_account_management_url: String,
    pub oauth_button_text: String,
    pub public_users: bool,
    pub trash_days: u32,
    pub user_delete_delay: u32,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerMediaTypesResponseDto {
    pub image: Vec<String>,
    pub video: Vec<String>,
    pub sidecar: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerApkLinksDto {
    pub arm64v8a: String,
    pub armeabiv7a: String,
    pub universal: String,
    #[serde(rename = "x86_64")]
    pub x86_64: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerStorageResponseDto {
    pub disk_available: String,
    pub disk_available_raw: i64,
    pub disk_size: String,
    pub disk_size_raw: i64,
    pub disk_usage_percentage: f64,
    pub disk_use: String,
    pub disk_use_raw: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UsageByUserDto {
    pub user_id: UserId,
    pub user_name: String,
    pub photos: i64,
    pub videos: i64,
    pub usage: i64,
    pub usage_photos: i64,
    pub usage_videos: i64,
    pub quota_size_in_bytes: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ServerStatsResponseDto {
    pub photos: i64,
    pub videos: i64,
    pub usage: i64,
    pub usage_photos: i64,
    pub usage_videos: i64,
    pub usage_by_user: Vec<UsageByUserDto>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LicenseKeyDto {
    pub activation_key: String,
    pub license_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LicenseResponseDto {
    pub activated_at: DateTime<Utc>,
    pub activation_key: String,
    pub license_key: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UserConfigDto {
    pub ffmpeg: SystemConfigFfmpegDto,
    pub machine_learning: SystemConfigMachineLearningDto,
    pub map_enabled: bool,
    pub oauth_enabled: bool,
    pub oauth_button_text: String,
    pub oauth_auto_launch: bool,
    pub password_login_enabled: bool,
    pub reverse_geocoding: SystemConfigReverseGeocodingDto,
    pub server: SystemConfigServerDto,
    pub trash: SystemConfigTrashDto,
    pub smtp_enabled: bool,
    pub custom_css: String,
}

impl From<&SystemConfigDto> for UserConfigDto {
    fn from(c: &SystemConfigDto) -> Self {
        Self {
            ffmpeg: c.ffmpeg.clone(),
            machine_learning: c.machine_learning.clone(),
            map_enabled: c.map_enabled,
            oauth_enabled: c.oauth.enabled,
            oauth_button_text: c.oauth.button_text.clone(),
            oauth_auto_launch: c.oauth.auto_launch,
            password_login_enabled: c.password_login.enabled,
            reverse_geocoding: c.reverse_geocoding.clone(),
            server: c.server.clone(),
            trash: c.trash.clone(),
            smtp_enabled: c.notifications.smtp_enabled,
            custom_css: c.custom_css.clone(),
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AdminConfigUpdateDto {
    pub storage_template: Option<SystemConfigStorageTemplateDto>,
    pub trash: Option<SystemConfigTrashDto>,
    pub oauth: Option<SystemConfigOAuthDto>,
    pub password_login: Option<SystemConfigPasswordLoginDto>,
    pub machine_learning: Option<SystemConfigMachineLearningDto>,
    pub ffmpeg: Option<SystemConfigFfmpegDto>,
    pub server: Option<SystemConfigServerDto>,
    pub reverse_geocoding: Option<SystemConfigReverseGeocodingDto>,
    pub backup: Option<SystemConfigBackupDto>,
    pub notifications: Option<SystemConfigNotificationsDto>,
    pub map_enabled: Option<bool>,
    pub custom_css: Option<String>,
}

impl AdminConfigUpdateDto {
    pub fn apply_to(self, mut base: SystemConfigDto) -> SystemConfigDto {
        if let Some(v) = self.storage_template {
            base.storage_template = v;
        }
        if let Some(v) = self.trash {
            base.trash = v;
        }
        if let Some(v) = self.oauth {
            base.oauth = v;
        }
        if let Some(v) = self.password_login {
            base.password_login = v;
        }
        if let Some(v) = self.machine_learning {
            base.machine_learning = v;
        }
        if let Some(v) = self.ffmpeg {
            base.ffmpeg = v;
        }
        if let Some(v) = self.server {
            base.server = v;
        }
        if let Some(v) = self.reverse_geocoding {
            base.reverse_geocoding = v;
        }
        if let Some(v) = self.backup {
            base.backup = v;
        }
        if let Some(v) = self.notifications {
            base.notifications = v;
        }
        if let Some(v) = self.map_enabled {
            base.map_enabled = v;
        }
        if let Some(v) = self.custom_css {
            base.custom_css = v;
        }
        base
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageTemplateConfigResponseDto {
    pub enabled: bool,
    pub hash_verification_enabled: bool,
    pub template: String,
    pub options: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageTemplatePreviewRequestDto {
    pub template: String,
    pub filename: Option<String>,
    pub ext: Option<String>,
    pub filetype: Option<String>,
    pub filetypefull: Option<String>,
    pub asset_id: Option<String>,
    pub album: Option<String>,
    pub date: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StorageTemplatePreviewResponseDto {
    pub path: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SystemConfigTemplateStorageOptionDto {
    pub day_options: Vec<String>,
    pub hour_options: Vec<String>,
    pub minute_options: Vec<String>,
    pub month_options: Vec<String>,
    pub preset_options: Vec<String>,
    pub second_options: Vec<String>,
    pub week_options: Vec<String>,
    pub year_options: Vec<String>,
    pub template_variables: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct AdminOnboardingDto {
    pub is_onboarded: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ReverseGeocodingStateResponseDto {
    pub last_import_file_name: Option<String>,
    pub last_update: Option<String>,
}

// ---------- Database Backups, Maintenance & Integrity ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBackupApiDto {
    pub filename: String,
    pub filesize: i64,
    pub timezone: String,
}

impl From<DatabaseBackupDto> for DatabaseBackupApiDto {
    fn from(v: DatabaseBackupDto) -> Self {
        Self {
            filename: v.filename,
            filesize: v.filesize,
            timezone: v.timezone,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBackupListApiResponseDto {
    pub backups: Vec<DatabaseBackupApiDto>,
}

impl From<DatabaseBackupListResponseDto> for DatabaseBackupListApiResponseDto {
    fn from(v: DatabaseBackupListResponseDto) -> Self {
        Self {
            backups: v.backups.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DatabaseBackupDeleteDto {
    pub backups: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StartRestoreRequestDto {
    pub filename: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceActionApi {
    Start,
    End,
    SelectDatabaseRestore,
    RestoreDatabase,
    Rollback,
}

impl From<MaintenanceAction> for MaintenanceActionApi {
    fn from(v: MaintenanceAction) -> Self {
        match v {
            MaintenanceAction::Start => Self::Start,
            MaintenanceAction::End => Self::End,
            MaintenanceAction::SelectDatabaseRestore => Self::SelectDatabaseRestore,
            MaintenanceAction::RestoreDatabase => Self::RestoreDatabase,
            MaintenanceAction::Rollback => Self::Rollback,
        }
    }
}

impl From<MaintenanceActionApi> for MaintenanceAction {
    fn from(v: MaintenanceActionApi) -> Self {
        match v {
            MaintenanceActionApi::Start => Self::Start,
            MaintenanceActionApi::End => Self::End,
            MaintenanceActionApi::SelectDatabaseRestore => Self::SelectDatabaseRestore,
            MaintenanceActionApi::RestoreDatabase => Self::RestoreDatabase,
            MaintenanceActionApi::Rollback => Self::Rollback,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceStatusApiResponseDto {
    pub active: bool,
    pub action: MaintenanceActionApi,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

impl From<MaintenanceStatusResponseDto> for MaintenanceStatusApiResponseDto {
    fn from(v: MaintenanceStatusResponseDto) -> Self {
        Self {
            active: v.active,
            action: v.action.into(),
            task: v.task,
            progress: v.progress,
            error: v.error,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SetMaintenanceModeApiDto {
    pub action: Option<MaintenanceActionApi>,
    pub restore_backup_filename: Option<String>,
    pub rollback_repository_id: Option<String>,
    pub rollback_snapshot_id: Option<String>,
}

impl From<SetMaintenanceModeApiDto> for SetMaintenanceModeDto {
    fn from(v: SetMaintenanceModeApiDto) -> Self {
        Self {
            action: v.action.map(Into::into),
            restore_backup_filename: v.restore_backup_filename,
            rollback_repository_id: v.rollback_repository_id,
            rollback_snapshot_id: v.rollback_snapshot_id,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceLoginDto {
    pub token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceAuthDto {
    pub username: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceDetectInstallStorageFolderApiDto {
    pub folder: String,
    pub files: i64,
    pub readable: bool,
    pub writable: bool,
}

impl From<MaintenanceDetectInstallStorageFolderDto> for MaintenanceDetectInstallStorageFolderApiDto {
    fn from(v: MaintenanceDetectInstallStorageFolderDto) -> Self {
        Self {
            folder: v.folder,
            files: v.files,
            readable: v.readable,
            writable: v.writable,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MaintenanceDetectInstallApiResponseDto {
    pub storage: Vec<MaintenanceDetectInstallStorageFolderApiDto>,
}

impl From<MaintenanceDetectInstallResponseDto> for MaintenanceDetectInstallApiResponseDto {
    fn from(v: MaintenanceDetectInstallResponseDto) -> Self {
        Self {
            storage: v.storage.into_iter().map(Into::into).collect(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct IntegritySummaryApiDto {
    #[serde(rename = "missing_file")]
    pub missing_file: u64,
    #[serde(rename = "untracked_file")]
    pub untracked_file: u64,
    #[serde(rename = "checksum_mismatch")]
    pub checksum_mismatch: u64,
    pub total: u64,
}

impl From<IntegritySummary> for IntegritySummaryApiDto {
    fn from(v: IntegritySummary) -> Self {
        Self {
            missing_file: v.missing_file,
            untracked_file: v.untracked_file,
            checksum_mismatch: v.checksum_mismatch,
            total: v.total,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct IntegrityReportApiDto {
    pub id: Uuid,
    #[serde(rename = "type")]
    pub report_type: IntegrityReportType,
    pub path: String,
    pub asset_id: Option<AssetId>,
    pub file_asset_id: Option<AssetFileId>,
    pub created_at: DateTime<Utc>,
}

impl From<IntegrityReportDto> for IntegrityReportApiDto {
    fn from(v: IntegrityReportDto) -> Self {
        Self {
            id: v.id,
            report_type: v.report_type,
            path: v.path,
            asset_id: v.asset_id,
            file_asset_id: v.file_asset_id,
            created_at: v.created_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct IntegrityReportListResponseDto {
    pub items: Vec<IntegrityReportApiDto>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct IntegrityReportQuery {
    #[serde(rename = "type")]
    pub report_type: Option<IntegrityReportType>,
    pub cursor: Option<String>,
    pub limit: Option<usize>,
}

// ---------- Sync v2 ----------

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncStreamRequestDto {
    pub types: Vec<SyncRequestType>,
    #[serde(default)]
    pub reset: Option<bool>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncAckSetRequestDto {
    pub acks: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncAckDeleteRequestDto {
    pub types: Option<Vec<SyncEntityType>>,
}
