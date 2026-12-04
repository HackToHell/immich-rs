use crate::dtos::{
    DatabaseBackupApiDto, DatabaseBackupDeleteDto, DatabaseBackupListApiResponseDto,
    IntegrityReportApiDto, IntegrityReportListResponseDto, IntegrityReportQuery,
    IntegritySummaryApiDto, MaintenanceAuthDto, MaintenanceDetectInstallApiResponseDto,
    MaintenanceLoginDto, MaintenanceStatusApiResponseDto, SetMaintenanceModeApiDto,
    StartRestoreRequestDto,
};
use axum::body::Bytes;
use axum::extract::{Multipart, Path, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::Response;
use axum::Json;
use immich_api_core::{
    require_admin, require_permission, AdminUser, AppState, HttpResult, OptionalAuth,
};
use immich_core::{ApiError, IntegrityReportType, Permission, StorageKey};
use immich_storage::IntegrityScanner;
use immich_sync::{
    validate_backup_filename, DatabaseBackupService, MaintenanceAction, MaintenanceService,
};
use utoipa_axum::router::OpenApiRouter;
use utoipa_axum::routes;
use uuid::Uuid;

pub const HEADER_MAINTENANCE_TOKEN: &str = "x-immich-maintenance-token";

fn backup_service(state: &AppState) -> DatabaseBackupService {
    let dir = state.config.app.media_location.join("backups");
    DatabaseBackupService::new(
        state.db.clone(),
        dir,
        state.config.app.database_url.clone(),
    )
}

fn maintenance_service(state: &AppState) -> MaintenanceService {
    MaintenanceService::new(
        state.db.clone(),
        state.config.app.media_location.clone(),
    )
}

fn integrity_scanner(state: &AppState) -> IntegrityScanner {
    IntegrityScanner::new(state.db.clone(), state.storage.clone())
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        // Database Backups (5 routes)
        .routes(routes!(list_database_backups, delete_database_backups))
        .routes(routes!(download_database_backup))
        .routes(routes!(upload_database_backup))
        .routes(routes!(start_database_restore))
        // Maintenance (4 routes)
        .routes(routes!(get_maintenance_status))
        .routes(routes!(set_maintenance_mode))
        .routes(routes!(maintenance_login))
        .routes(routes!(detect_prior_install))
        // Integrity (5 routes)
        .routes(routes!(get_integrity_summary))
        .routes(routes!(list_integrity_reports))
        .routes(routes!(download_integrity_report_file))
        .routes(routes!(export_integrity_report_csv))
        .routes(routes!(delete_integrity_report))
}

async fn authorize_admin_or_maintenance(
    state: &AppState,
    headers: &HeaderMap,
    opt_auth: &OptionalAuth,
) -> Result<(), ApiError> {
    if let Some(ref p) = opt_auth.0
        && require_admin(p).is_ok()
        && require_permission(p, Permission::Maintenance).is_ok()
    {
        return Ok(());
    }
    if let Some(token) = headers
        .get(HEADER_MAINTENANCE_TOKEN)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        let maint = maintenance_service(state);
        if maint.verify_maintenance_token(token).await? {
            return Ok(());
        }
    }
    Err(ApiError::Forbidden(
        "administrator privileges or valid maintenance token required".into(),
    ))
}

// ---------- Database Backups ----------

#[utoipa::path(
    get,
    path = "/admin/database-backups",
    tag = "Database Backups (admin)",
    responses((status = 200, body = DatabaseBackupListApiResponseDto))
)]
pub async fn list_database_backups(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<DatabaseBackupListApiResponseDto>> {
    if principal.api_key.is_some()
        && require_permission(&principal, Permission::BackupList).is_err()
    {
        require_permission(&principal, Permission::Maintenance)?;
    }
    let svc = backup_service(&state);
    let res = svc.list_backups_response().await?;
    Ok(Json(res.into()))
}

#[utoipa::path(
    get,
    path = "/admin/database-backups/{filename}",
    tag = "Database Backups (admin)",
    params(("filename" = String, Path, description = "Backup filename")),
    responses((status = 200, content_type = "application/octet-stream", body = Vec<u8>))
)]
pub async fn download_database_backup(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(filename): Path<String>,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::BackupDownload)?;
    let svc = backup_service(&state);
    let path = svc.get_backup_path(&filename).await?;
    let bytes = tokio::fs::read(&path)
        .await
        .map_err(|e| ApiError::Internal(format!("read backup {filename}: {e}")))?;
    let mut resp = Response::new(axum::body::Body::from(bytes));
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    if let Ok(cd) = HeaderValue::from_str(&format!("attachment; filename=\"{filename}\"")) {
        hdrs.insert(header::CONTENT_DISPOSITION, cd);
    }
    Ok(resp)
}

#[utoipa::path(
    post,
    path = "/admin/database-backups/upload",
    tag = "Database Backups (admin)",
    request_body(content = String, content_type = "multipart/form-data"),
    responses((status = 201, body = DatabaseBackupApiDto))
)]
pub async fn upload_database_backup(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    mut multipart: Multipart,
) -> HttpResult<(StatusCode, Json<DatabaseBackupApiDto>)> {
    require_permission(&principal, Permission::BackupUpload)?;
    let mut found: Option<(String, Vec<u8>)> = None;
    while let Some(field) = multipart
        .next_field()
        .await
        .map_err(|e| ApiError::BadRequest(format!("invalid multipart form: {e}")))?
    {
        let name = field.name().unwrap_or_default().to_string();
        let filename = field.file_name().map(str::to_string);
        if name == "file" || filename.is_some() {
            let fname = filename.ok_or_else(|| {
                ApiError::BadRequest("uploaded backup field missing filename".into())
            })?;
            validate_backup_filename(&fname)?;
            let data = field
                .bytes()
                .await
                .map_err(|e| ApiError::BadRequest(format!("failed reading upload: {e}")))?;
            found = Some((fname, data.to_vec()));
            break;
        }
    }

    let (filename, data) = found.ok_or_else(|| {
        ApiError::BadRequest("multipart form missing backup file field".into())
    })?;
    let svc = backup_service(&state);
    let dto = svc.register_uploaded_backup(&filename, &data).await?;
    Ok((StatusCode::CREATED, Json(dto.into())))
}

#[utoipa::path(
    delete,
    path = "/admin/database-backups",
    tag = "Database Backups (admin)",
    request_body = DatabaseBackupDeleteDto,
    responses((status = 200))
)]
pub async fn delete_database_backups(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<DatabaseBackupDeleteDto>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::BackupDelete)?;
    let svc = backup_service(&state);
    svc.delete_backups(&body.backups).await?;
    Ok(StatusCode::OK)
}

#[utoipa::path(
    post,
    path = "/admin/database-backups/start-restore",
    tag = "Database Backups (admin)",
    request_body = Option<StartRestoreRequestDto>,
    responses((status = 201, body = MaintenanceStatusApiResponseDto))
)]
pub async fn start_database_restore(
    State(state): State<AppState>,
    headers: HeaderMap,
    opt_auth: OptionalAuth,
    body: Bytes,
) -> HttpResult<(StatusCode, Json<MaintenanceStatusApiResponseDto>)> {
    authorize_admin_or_maintenance(&state, &headers, &opt_auth).await?;
    let req: StartRestoreRequestDto = if body.is_empty() {
        StartRestoreRequestDto::default()
    } else {
        serde_json::from_slice(&body)
            .map_err(|e| ApiError::BadRequest(format!("invalid start-restore body: {e}")))?
    };

    let maint = maintenance_service(&state);
    let status = maint
        .set_mode(MaintenanceAction::RestoreDatabase, req.filename.clone(), None, None)
        .await?;

    if let Some(filename) = req.filename {
        let backups = backup_service(&state);
        backups.restore_backup(&filename).await?;
    }

    Ok((StatusCode::CREATED, Json(status.into())))
}

// ---------- Maintenance ----------

#[utoipa::path(
    get,
    path = "/admin/maintenance/status",
    tag = "Maintenance (admin)",
    responses((status = 200, body = MaintenanceStatusApiResponseDto))
)]
pub async fn get_maintenance_status(
    State(state): State<AppState>,
) -> HttpResult<Json<MaintenanceStatusApiResponseDto>> {
    let svc = maintenance_service(&state);
    let status = svc.get_status().await?;
    Ok(Json(status.into()))
}

#[utoipa::path(
    post,
    path = "/admin/maintenance",
    tag = "Maintenance (admin)",
    request_body = SetMaintenanceModeApiDto,
    responses((status = 201, body = MaintenanceStatusApiResponseDto))
)]
pub async fn set_maintenance_mode(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Json(body): Json<SetMaintenanceModeApiDto>,
) -> HttpResult<(StatusCode, Json<MaintenanceStatusApiResponseDto>)> {
    require_permission(&principal, Permission::Maintenance)?;
    let action = body
        .action
        .ok_or_else(|| ApiError::BadRequest("action is required".into()))?;
    let svc = maintenance_service(&state);
    let res = svc
        .set_mode(
            action.into(),
            body.restore_backup_filename,
            body.rollback_repository_id,
            body.rollback_snapshot_id,
        )
        .await?;
    Ok((StatusCode::CREATED, Json(res.into())))
}

#[utoipa::path(
    post,
    path = "/admin/maintenance/login",
    tag = "Maintenance (admin)",
    request_body = MaintenanceLoginDto,
    responses((status = 201, body = MaintenanceAuthDto))
)]
pub async fn maintenance_login(
    State(state): State<AppState>,
    Json(body): Json<MaintenanceLoginDto>,
) -> HttpResult<(StatusCode, Json<MaintenanceAuthDto>)> {
    let token = body
        .token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| ApiError::Unauthorized("maintenance token is required".into()))?;

    let svc = maintenance_service(&state);
    if !svc.verify_maintenance_token(token).await? {
        return Err(ApiError::Unauthorized("invalid maintenance token".into()).into());
    }

    Ok((
        StatusCode::CREATED,
        Json(MaintenanceAuthDto {
            username: "maintenance".to_string(),
        }),
    ))
}

#[utoipa::path(
    get,
    path = "/admin/maintenance/detect-install",
    tag = "Maintenance (admin)",
    responses((status = 200, body = MaintenanceDetectInstallApiResponseDto))
)]
pub async fn detect_prior_install(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<MaintenanceDetectInstallApiResponseDto>> {
    require_permission(&principal, Permission::Maintenance)?;
    let svc = maintenance_service(&state);
    let res = svc.detect_prior_install().await?;
    Ok(Json(res.into()))
}

// ---------- Integrity ----------

#[utoipa::path(
    get,
    path = "/admin/integrity/summary",
    tag = "Integrity (admin)",
    responses((status = 200, body = IntegritySummaryApiDto))
)]
pub async fn get_integrity_summary(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
) -> HttpResult<Json<IntegritySummaryApiDto>> {
    require_permission(&principal, Permission::Maintenance)?;
    let scanner = integrity_scanner(&state);
    let summary = scanner.summary().await?;
    Ok(Json(summary.into()))
}

#[utoipa::path(
    get,
    path = "/admin/integrity/report",
    tag = "Integrity (admin)",
    params(IntegrityReportQuery),
    responses((status = 200, body = IntegrityReportListResponseDto))
)]
pub async fn list_integrity_reports(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Query(query): Query<IntegrityReportQuery>,
) -> HttpResult<Json<IntegrityReportListResponseDto>> {
    require_permission(&principal, Permission::Maintenance)?;
    let scanner = integrity_scanner(&state);
    let all = scanner.list_reports(query.report_type).await?;
    let limit = query.limit.unwrap_or(500).clamp(1, 2000);
    let start_idx = match query.cursor.as_deref() {
        Some(c) => {
            let cursor_id = Uuid::parse_str(c)
                .map_err(|_| ApiError::BadRequest(format!("invalid integrity cursor: {c}")))?;
            all.iter()
                .position(|r| r.id == cursor_id)
                .map_or(0, |pos| pos + 1)
        }
        None => 0,
    };

    let slice = all.into_iter().skip(start_idx).take(limit + 1).collect::<Vec<_>>();
    let has_more = slice.len() > limit;
    let items: Vec<IntegrityReportApiDto> = slice
        .into_iter()
        .take(limit)
        .map(Into::into)
        .collect();
    let next_cursor = if has_more {
        items.last().map(|r| r.id.to_string())
    } else {
        None
    };

    Ok(Json(IntegrityReportListResponseDto { items, next_cursor }))
}

#[utoipa::path(
    get,
    path = "/admin/integrity/report/{id}/file",
    tag = "Integrity (admin)",
    params(("id" = Uuid, Path, description = "Integrity report ID")),
    responses((status = 200, content_type = "application/octet-stream", body = Vec<u8>))
)]
pub async fn download_integrity_report_file(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<Uuid>,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::Maintenance)?;
    let path: Option<String> = sqlx::query_scalar(
        "SELECT path FROM integrity_reports WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(state.db.pool())
    .await?;

    let path = path.ok_or_else(|| ApiError::NotFound(format!("integrity report {id} not found")))?;
    let key = StorageKey::parse(&path)?;
    let data = state.storage.get_bytes(&key).await?;

    let mut resp = Response::new(axum::body::Body::from(data));
    resp.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/octet-stream"),
    );
    Ok(resp)
}

fn parse_report_type_param(raw: &str) -> Result<Option<IntegrityReportType>, ApiError> {
    match raw {
        "all" => Ok(None),
        "missing_file" | "missing-file" | "missingFile" => Ok(Some(IntegrityReportType::MissingFile)),
        "untracked_file" | "untracked-file" | "untrackedFile" => {
            Ok(Some(IntegrityReportType::UntrackedFile))
        }
        "checksum_mismatch" | "checksum-mismatch" | "checksumMismatch" => {
            Ok(Some(IntegrityReportType::ChecksumMismatch))
        }
        other => Err(ApiError::BadRequest(format!(
            "invalid integrity report type: {other}"
        ))),
    }
}

#[utoipa::path(
    get,
    path = "/admin/integrity/report/{type}/csv",
    tag = "Integrity (admin)",
    params(("type" = String, Path, description = "Report type (missing_file | untracked_file | checksum_mismatch | all)")),
    responses((status = 200, content_type = "text/csv", body = String))
)]
pub async fn export_integrity_report_csv(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(report_type_raw): Path<String>,
) -> HttpResult<Response> {
    require_permission(&principal, Permission::Maintenance)?;
    let report_type = parse_report_type_param(&report_type_raw)?;
    let scanner = integrity_scanner(&state);
    let csv = scanner.export_csv(report_type).await?;

    let mut resp = Response::new(axum::body::Body::from(csv));
    let hdrs = resp.headers_mut();
    hdrs.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/csv; charset=utf-8"),
    );
    hdrs.insert(
        header::CONTENT_DISPOSITION,
        HeaderValue::from_static("attachment; filename=\"integrity-report.csv\""),
    );
    Ok(resp)
}

#[utoipa::path(
    delete,
    path = "/admin/integrity/report/{id}",
    tag = "Integrity (admin)",
    params(("id" = Uuid, Path, description = "Integrity report ID")),
    responses((status = 200))
)]
pub async fn delete_integrity_report(
    State(state): State<AppState>,
    AdminUser(principal): AdminUser,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    require_permission(&principal, Permission::Maintenance)?;
    let res = sqlx::query("DELETE FROM integrity_reports WHERE id = $1")
        .bind(id)
        .execute(state.db.pool())
        .await?;
    if res.rows_affected() == 0 {
        return Err(ApiError::NotFound(format!("integrity report {id} not found")).into());
    }
    Ok(StatusCode::OK)
}
