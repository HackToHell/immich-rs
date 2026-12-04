use crate::dtos::{
    JobCreateApiDto, LegacyQueueCommand, QueueCommandApiDto, QueueDeleteApiDto,
    QueueJobResponseApiDto, QueueJobsQuery, QueueResponseApiDto, QueueResponseLegacyApiDto,
    QueueStatisticsApiDto, QueueStatusLegacyApiDto, QueueUpdateApiDto, QueuesResponseLegacyApiDto,
    RetryFailedResponseDto,
};
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::Json;
use immich_api_core::{require_permission, AdminUser, AppState, HttpResult};
use immich_core::{ApiError, Job, JobName, Permission, QueueName};
use immich_db::QueueStatsDto;
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(list_queues))
        .routes(routes!(get_queue, update_queue))
        .routes(routes!(list_queue_jobs, delete_queue_jobs))
        .routes(routes!(retry_failed_jobs))
        .routes(routes!(list_jobs_legacy, create_job_legacy))
        .routes(routes!(run_job_command_legacy))
}

fn parse_queue_name(name: &str) -> Result<QueueName, ApiError> {
    QueueName::from_str_opt(name).ok_or_else(|| ApiError::BadRequest(format!("unknown queue: {name}")))
}

async fn get_single_queue_stats(state: &AppState, queue: QueueName) -> Result<QueueStatsDto, ApiError> {
    let all = state.jobs.stats().await?;
    all.into_iter()
        .find(|s| s.name == queue.as_str())
        .ok_or_else(|| ApiError::NotFound(format!("queue '{}' not found", queue.as_str())))
}

#[utoipa::path(
    get,
    path = "/queues",
    tag = "Queues",
    responses((status = 200, body = Vec<QueueResponseApiDto>))
)]
pub async fn list_queues(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<Vec<QueueResponseApiDto>>> {
    require_permission(&principal, Permission::QueueRead)?;
    let stats = state.jobs.stats().await?;
    Ok(Json(stats.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/queues/{name}",
    tag = "Queues",
    params(("name" = String, Path, description = "Queue name")),
    responses((status = 200, body = QueueResponseApiDto))
)]
pub async fn get_queue(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
) -> HttpResult<Json<QueueResponseApiDto>> {
    require_permission(&principal, Permission::QueueRead)?;
    let queue = parse_queue_name(&name)?;
    let stats = get_single_queue_stats(&state, queue).await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    put,
    path = "/queues/{name}",
    tag = "Queues",
    params(("name" = String, Path, description = "Queue name")),
    request_body = QueueUpdateApiDto,
    responses((status = 200, body = QueueResponseApiDto))
)]
pub async fn update_queue(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    Json(body): Json<QueueUpdateApiDto>,
) -> HttpResult<Json<QueueResponseApiDto>> {
    require_permission(&principal, Permission::QueueUpdate)?;
    let queue = parse_queue_name(&name)?;
    if let Some(paused) = body.is_paused {
        state.jobs.set_paused(queue, paused).await?;
    }
    if let Some(concurrency) = body.concurrency {
        if concurrency < 1 {
            return Err(ApiError::BadRequest("concurrency must be >= 1".into()).into());
        }
        state.jobs.set_concurrency(queue, concurrency).await?;
    }
    let stats = get_single_queue_stats(&state, queue).await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    get,
    path = "/queues/{name}/jobs",
    tag = "Queues",
    params(
        ("name" = String, Path, description = "Queue name"),
        QueueJobsQuery
    ),
    responses((status = 200, body = Vec<QueueJobResponseApiDto>))
)]
pub async fn list_queue_jobs(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    Query(query): Query<QueueJobsQuery>,
) -> HttpResult<Json<Vec<QueueJobResponseApiDto>>> {
    require_permission(&principal, Permission::QueueJobRead)?;
    let queue = parse_queue_name(&name)?;
    let jobs = state
        .jobs
        .list_jobs(queue, query.status.as_deref(), query.limit.unwrap_or(100))
        .await?;
    Ok(Json(jobs.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    delete,
    path = "/queues/{name}/jobs",
    tag = "Queues",
    params(("name" = String, Path, description = "Queue name")),
    request_body(content = Option<QueueDeleteApiDto>, description = "Optional delete options"),
    responses((status = 204))
)]
pub async fn delete_queue_jobs(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    body: Bytes,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::QueueJobDelete)?;
    let queue = parse_queue_name(&name)?;
    let opts: QueueDeleteApiDto = if body.is_empty() {
        QueueDeleteApiDto::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid queue delete body: {e}")))?
    };

    state.jobs.empty_queue(queue).await?;
    if opts.failed {
        state.jobs.clear_failed(queue).await?;
    }
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    post,
    path = "/queues/{name}/retry-failed",
    tag = "Queues",
    params(("name" = String, Path, description = "Queue name")),
    responses((status = 200, body = RetryFailedResponseDto))
)]
pub async fn retry_failed_jobs(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
) -> HttpResult<Json<RetryFailedResponseDto>> {
    require_permission(&principal, Permission::QueueJobUpdate)?;
    let queue = parse_queue_name(&name)?;
    let retried = state.jobs.retry_failed(queue).await?;
    if retried > 0 {
        state.jobs.notify_coalesced(queue.as_str()).await;
    }
    Ok(Json(RetryFailedResponseDto { retried }))
}

// ---------- Legacy /jobs routes ----------

fn default_legacy_queue() -> QueueResponseLegacyApiDto {
    QueueResponseLegacyApiDto {
        job_counts: QueueStatisticsApiDto {
            active: 0,
            completed: 0,
            delayed: 0,
            failed: 0,
            paused: 0,
            waiting: 0,
        },
        queue_status: QueueStatusLegacyApiDto {
            is_active: false,
            is_paused: false,
        },
    }
}

#[utoipa::path(
    get,
    path = "/jobs",
    tag = "Jobs",
    responses((status = 200, body = QueuesResponseLegacyApiDto))
)]
pub async fn list_jobs_legacy(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<QueuesResponseLegacyApiDto>> {
    require_permission(&principal, Permission::JobRead)?;
    let stats = state.jobs.stats().await?;
    let mut map: std::collections::HashMap<String, QueueResponseLegacyApiDto> = stats
        .into_iter()
        .map(|s| (s.name.clone(), s.into()))
        .collect();

    let take = |map: &mut std::collections::HashMap<String, QueueResponseLegacyApiDto>,
                q: QueueName|
     -> QueueResponseLegacyApiDto {
        map.remove(q.as_str()).unwrap_or_else(default_legacy_queue)
    };

    Ok(Json(QueuesResponseLegacyApiDto {
        background_task: take(&mut map, QueueName::BackgroundTask),
        backup_database: take(&mut map, QueueName::BackupDatabase),
        duplicate_detection: take(&mut map, QueueName::DuplicateDetection),
        editor: take(&mut map, QueueName::Editor),
        face_detection: take(&mut map, QueueName::FaceDetection),
        facial_recognition: take(&mut map, QueueName::FacialRecognition),
        integrity_check: take(&mut map, QueueName::IntegrityCheck),
        library: take(&mut map, QueueName::Library),
        metadata_extraction: take(&mut map, QueueName::MetadataExtraction),
        migration: take(&mut map, QueueName::Migration),
        notifications: take(&mut map, QueueName::Notifications),
        ocr: take(&mut map, QueueName::Ocr),
        search: take(&mut map, QueueName::Search),
        sidecar: take(&mut map, QueueName::Sidecar),
        smart_search: take(&mut map, QueueName::SmartSearch),
        storage_template_migration: take(&mut map, QueueName::StorageTemplateMigration),
        thumbnail_generation: take(&mut map, QueueName::ThumbnailGeneration),
        video_conversion: take(&mut map, QueueName::VideoConversion),
        workflow: take(&mut map, QueueName::Workflow),
    }))
}

#[utoipa::path(
    post,
    path = "/jobs",
    tag = "Jobs",
    request_body = JobCreateApiDto,
    responses((status = 204))
)]
pub async fn create_job_legacy(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<JobCreateApiDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::JobCreate)?;
    let job = map_manual_job_name(&body.name)?;
    state.jobs.enqueue_now(&job, 0, None).await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    put,
    path = "/jobs/{name}",
    tag = "Jobs",
    params(("name" = String, Path, description = "Queue name")),
    request_body = QueueCommandApiDto,
    responses((status = 200, body = QueueResponseLegacyApiDto))
)]
pub async fn run_job_command_legacy(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(name): Path<String>,
    Json(body): Json<QueueCommandApiDto>,
) -> HttpResult<Json<QueueResponseLegacyApiDto>> {
    require_permission(&principal, Permission::JobCreate)?;
    let queue = parse_queue_name(&name)?;
    match body.command {
        LegacyQueueCommand::Start => {
            state.jobs.set_paused(queue, false).await?;
            state.jobs.promote_delayed().await?;
            state.jobs.notify_coalesced(queue.as_str()).await;
        }
        LegacyQueueCommand::Pause => {
            state.jobs.set_paused(queue, true).await?;
        }
        LegacyQueueCommand::Resume => {
            state.jobs.set_paused(queue, false).await?;
            state.jobs.notify_coalesced(queue.as_str()).await;
        }
        LegacyQueueCommand::Empty => {
            state.jobs.empty_queue(queue).await?;
        }
        LegacyQueueCommand::ClearFailed => {
            state.jobs.clear_failed(queue).await?;
        }
    }
    let stats = get_single_queue_stats(&state, queue).await?;
    Ok(Json(stats.into()))
}

fn map_manual_job_name(raw: &str) -> Result<Job, ApiError> {
    match raw {
        "backup-database" | "DatabaseBackup" => Ok(Job::DatabaseBackup),
        "person-cleanup" | "PersonCleanup" => Ok(Job::Custom {
            queue: QueueName::BackgroundTask,
            job_name: JobName::PersonCleanup,
            dedup_key: Some("manual:person-cleanup".into()),
            payload: serde_json::json!({}),
        }),
        "tag-cleanup" | "TagCleanup" => Ok(Job::Custom {
            queue: QueueName::BackgroundTask,
            job_name: JobName::TagCleanup,
            dedup_key: Some("manual:tag-cleanup".into()),
            payload: serde_json::json!({}),
        }),
        "user-cleanup" | "UserDeleteCheck" => Ok(Job::Custom {
            queue: QueueName::BackgroundTask,
            job_name: JobName::UserDeleteCheck,
            dedup_key: Some("manual:user-cleanup".into()),
            payload: serde_json::json!({}),
        }),
        "memory-cleanup" | "MemoryCleanup" => Ok(Job::Custom {
            queue: QueueName::BackgroundTask,
            job_name: JobName::MemoryCleanup,
            dedup_key: Some("manual:memory-cleanup".into()),
            payload: serde_json::json!({}),
        }),
        "memory-create" | "MemoryGenerate" => Ok(Job::Custom {
            queue: QueueName::BackgroundTask,
            job_name: JobName::MemoryGenerate,
            dedup_key: Some("manual:memory-create".into()),
            payload: serde_json::json!({}),
        }),
        "integrity-missing-files" | "integrity-missing-files-refresh" => Ok(Job::IntegrityCheck {
            report_type: "missing_file".into(),
        }),
        "integrity-untracked-files" | "integrity-untracked-files-refresh" => {
            Ok(Job::IntegrityCheck {
                report_type: "untracked_file".into(),
            })
        }
        "integrity-checksum-mismatch" | "integrity-checksum-mismatch-refresh" => {
            Ok(Job::IntegrityCheck {
                report_type: "checksum_mismatch".into(),
            })
        }
        "integrity-missing-files-delete-all" => Ok(Job::Custom {
            queue: QueueName::IntegrityCheck,
            job_name: JobName::IntegrityDeleteReportType,
            dedup_key: Some("integrity:delete:missing_file".into()),
            payload: serde_json::json!({ "reportType": "missing_file" }),
        }),
        "integrity-untracked-files-delete-all" => Ok(Job::Custom {
            queue: QueueName::IntegrityCheck,
            job_name: JobName::IntegrityDeleteReportType,
            dedup_key: Some("integrity:delete:untracked_file".into()),
            payload: serde_json::json!({ "reportType": "untracked_file" }),
        }),
        "integrity-checksum-mismatch-delete-all" => Ok(Job::Custom {
            queue: QueueName::IntegrityCheck,
            job_name: JobName::IntegrityDeleteReportType,
            dedup_key: Some("integrity:delete:checksum_mismatch".into()),
            payload: serde_json::json!({ "reportType": "checksum_mismatch" }),
        }),
        other => Err(ApiError::BadRequest(format!("unknown manual job name: {other}"))),
    }
}
