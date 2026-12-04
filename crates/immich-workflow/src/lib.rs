//! immich-workflow: Extism WASM plugin host (fuel/memory/epoch + SSRF guard), built-in steps, cron, notifications & SMTP.

pub mod cron_scheduler;
pub mod notifications;
pub mod plugin_runtime;
pub mod ssrf;
pub mod workflow;

pub use cron_scheduler::{CronScheduler, ScheduledTask, ScheduledTaskKind};
pub use notifications::{
    level_from_str, level_to_str, preview_email_template, render_email_template, type_from_str,
    type_to_str, CreateNotificationInput, EmailDispatcher, EmailPreviewDto, EmailTemplateKind,
    GroupNotificationInput, ListNotificationsFilter, NotificationDto, NotificationService,
    RenderedEmail, UpdateNotificationInput,
};
pub use plugin_runtime::{
    ExtismPluginRuntime, PluginDto, PluginMethodDto, PluginTemplateDto, RegisterPluginInput,
    RegisterPluginMethodInput,
};
pub use ssrf::{
    is_public_ip, validate_public_ip, HttpResponseData, SsrfGuard, ValidatedTarget,
    DEFAULT_MAX_RESPONSE_BYTES,
};
pub use workflow::{
    sanitize_export_config, CreateWorkflowInput, UpdateWorkflowInput, WorkflowDto, WorkflowEngine,
    WorkflowLogDto, WorkflowRunResult, WorkflowShareExportDto, WorkflowShareExportStepDto,
    WorkflowStepDto, WorkflowStepInput, WorkflowStepRunOutcome, WorkflowTriggerInfo,
    ALL_BUILTIN_ACTIONS, BUILTIN_ACTION_ADD_TAG, BUILTIN_ACTION_ADD_TO_ALBUM,
    BUILTIN_ACTION_ENQUEUE_JOB, BUILTIN_ACTION_NOTIFY_USER, BUILTIN_ACTION_SET_ARCHIVED,
    BUILTIN_ACTION_SET_FAVORITE, BUILTIN_ACTION_WEBHOOK, BUILTIN_FILTER_SEARCH_AST,
};
