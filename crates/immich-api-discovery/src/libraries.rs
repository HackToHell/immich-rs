use axum::extract::{Path, State};
use axum::Json;
use chrono::{DateTime, Utc};
use http::StatusCode;
use immich_api_core::{require_permission, AppState, AuthUser, HttpResult};
use immich_assets::{
    CreateLibraryDto, LibraryResponseDto, LibraryScanResult, LibraryService, LibraryStatsDto,
    UpdateLibraryDto, ValidateLibraryDto, ValidateLibraryResponseDto, ValidatePathResult,
};
use immich_core::{LibraryId, Permission, UserId};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateLibraryRequest {
    pub owner_id: Option<UserId>,
    pub name: String,
    #[serde(default)]
    pub import_paths: Vec<String>,
    #[serde(default)]
    pub exclusion_patterns: Vec<String>,
    #[serde(default)]
    pub is_read_only: bool,
    #[serde(default = "default_true")]
    pub watch_enabled: bool,
}

fn default_true() -> bool {
    true
}

impl From<CreateLibraryRequest> for CreateLibraryDto {
    fn from(r: CreateLibraryRequest) -> Self {
        Self {
            owner_id: r.owner_id,
            name: r.name,
            import_paths: r.import_paths,
            exclusion_patterns: r.exclusion_patterns,
            is_read_only: r.is_read_only,
            watch_enabled: r.watch_enabled,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UpdateLibraryRequest {
    pub name: Option<String>,
    pub import_paths: Option<Vec<String>>,
    pub exclusion_patterns: Option<Vec<String>>,
    pub is_read_only: Option<bool>,
    pub watch_enabled: Option<bool>,
}

impl From<UpdateLibraryRequest> for UpdateLibraryDto {
    fn from(r: UpdateLibraryRequest) -> Self {
        Self {
            name: r.name,
            import_paths: r.import_paths,
            exclusion_patterns: r.exclusion_patterns,
            is_read_only: r.is_read_only,
            watch_enabled: r.watch_enabled,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LibraryApiDto {
    pub id: LibraryId,
    pub owner_id: UserId,
    pub name: String,
    pub import_paths: Vec<String>,
    pub exclusion_patterns: Vec<String>,
    pub is_read_only: bool,
    pub watch_enabled: bool,
    pub asset_count: i64,
    pub refreshed_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<LibraryResponseDto> for LibraryApiDto {
    fn from(l: LibraryResponseDto) -> Self {
        Self {
            id: l.id,
            owner_id: l.owner_id,
            name: l.name,
            import_paths: l.import_paths,
            exclusion_patterns: l.exclusion_patterns,
            is_read_only: l.is_read_only,
            watch_enabled: l.watch_enabled,
            asset_count: l.asset_count,
            refreshed_at: l.refreshed_at,
            created_at: l.created_at,
            updated_at: l.updated_at,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LibraryStatsApiDto {
    pub photos: i64,
    pub videos: i64,
    pub total: i64,
    pub usage: i64,
}

impl From<LibraryStatsDto> for LibraryStatsApiDto {
    fn from(s: LibraryStatsDto) -> Self {
        Self {
            photos: s.photos,
            videos: s.videos,
            total: s.total,
            usage: s.usage,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScanLibraryRequest {
    #[serde(default)]
    pub refresh_modified_files: bool,
    #[serde(default)]
    pub refresh_all_files: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LibraryScanResultApiDto {
    pub scanned: u64,
    pub imported: u64,
    pub duplicates: u64,
    pub updated: u64,
    pub offline: u64,
    pub errors: Vec<String>,
}

impl From<LibraryScanResult> for LibraryScanResultApiDto {
    fn from(r: LibraryScanResult) -> Self {
        Self {
            scanned: r.scanned,
            imported: r.imported,
            duplicates: r.duplicates,
            updated: r.updated,
            offline: r.offline,
            errors: r.errors,
        }
    }
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ValidateLibraryRequest {
    pub import_paths: Option<Vec<String>>,
    pub exclusion_patterns: Option<Vec<String>>,
}

impl From<ValidateLibraryRequest> for ValidateLibraryDto {
    fn from(r: ValidateLibraryRequest) -> Self {
        Self {
            import_paths: r.import_paths,
            exclusion_patterns: r.exclusion_patterns,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ValidatePathResultApiDto {
    pub import_path: String,
    pub is_valid: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

impl From<ValidatePathResult> for ValidatePathResultApiDto {
    fn from(r: ValidatePathResult) -> Self {
        Self {
            import_path: r.import_path,
            is_valid: r.is_valid,
            message: r.message,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ValidateLibraryResponseApiDto {
    pub import_paths: Vec<ValidatePathResultApiDto>,
}

impl From<ValidateLibraryResponseDto> for ValidateLibraryResponseApiDto {
    fn from(r: ValidateLibraryResponseDto) -> Self {
        Self {
            import_paths: r.import_paths.into_iter().map(Into::into).collect(),
        }
    }
}

fn library_service(state: &AppState) -> LibraryService {
    LibraryService::new(
        state.db.clone(),
        state.jobs.clone(),
        state.clock.clone(),
        state.db.timeouts(),
    )
}

#[utoipa::path(
    get,
    path = "/libraries",
    tag = "Libraries",
    responses(
        (status = 200, description = "List external libraries", body = Vec<LibraryApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_libraries(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<LibraryApiDto>>> {
    let libs = library_service(&state).list(&principal).await?;
    Ok(Json(libs.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    post,
    path = "/libraries",
    tag = "Libraries",
    request_body = CreateLibraryRequest,
    responses(
        (status = 201, description = "Create external library", body = LibraryApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn create_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Json(req): Json<CreateLibraryRequest>,
) -> HttpResult<(StatusCode, Json<LibraryApiDto>)> {
    immich_api_core::require_admin(&principal)?;
    validate_safe_import_paths(&state, &req.import_paths)?;
    let lib = library_service(&state).create(&principal, req.into()).await?;
    Ok((StatusCode::CREATED, Json(lib.into())))
}

#[utoipa::path(
    get,
    path = "/libraries/{id}",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    responses(
        (status = 200, description = "Get external library", body = LibraryApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<LibraryApiDto>> {
    let lib = library_service(&state)
        .get(&principal, LibraryId::from_uuid(id))
        .await?;
    Ok(Json(lib.into()))
}

#[utoipa::path(
    put,
    path = "/libraries/{id}",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    request_body = UpdateLibraryRequest,
    responses(
        (status = 200, description = "Update external library", body = LibraryApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn update_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    Json(req): Json<UpdateLibraryRequest>,
) -> HttpResult<Json<LibraryApiDto>> {
    immich_api_core::require_admin(&principal)?;
    if let Some(ref paths) = req.import_paths {
        validate_safe_import_paths(&state, paths)?;
    }
    let lib = library_service(&state)
        .update(&principal, LibraryId::from_uuid(id), req.into())
        .await?;
    Ok(Json(lib.into()))
}

#[utoipa::path(
    delete,
    path = "/libraries/{id}",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    responses(
        (status = 204, description = "Delete external library"),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn delete_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<StatusCode> {
    immich_api_core::require_admin(&principal)?;
    library_service(&state)
        .delete(&principal, LibraryId::from_uuid(id))
        .await?;
    Ok(StatusCode::NO_CONTENT)
}

#[utoipa::path(
    get,
    path = "/libraries/{id}/statistics",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    responses(
        (status = 200, description = "External library statistics", body = LibraryStatsApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_library_statistics(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
) -> HttpResult<Json<LibraryStatsApiDto>> {
    let stats = library_service(&state)
        .statistics(&principal, LibraryId::from_uuid(id))
        .await?;
    Ok(Json(stats.into()))
}

#[utoipa::path(
    post,
    path = "/libraries/{id}/scan",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    request_body(content = Option<ScanLibraryRequest>, description = "Optional scan options"),
    responses(
        (status = 200, description = "Scan external library", body = LibraryScanResultApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn scan_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    body: Option<Json<ScanLibraryRequest>>,
) -> HttpResult<Json<LibraryScanResultApiDto>> {
    immich_api_core::require_admin(&principal)?;
    require_permission(&principal, Permission::LibraryUpdate)?;
    let opts = body.map(|b| b.0).unwrap_or_default();
    let force = opts.refresh_all_files || opts.refresh_modified_files;
    let res = library_service(&state)
        .scan_library(
            &principal,
            LibraryId::from_uuid(id),
            force,
            state.ingest.as_ref(),
        )
        .await?;
    Ok(Json(res.into()))
}

#[utoipa::path(
    post,
    path = "/libraries/{id}/validate",
    tag = "Libraries",
    params(("id" = Uuid, Path, description = "Library ID")),
    request_body(content = Option<ValidateLibraryRequest>, description = "Paths and exclusions to validate"),
    responses(
        (status = 200, description = "Validate library import paths", body = ValidateLibraryResponseApiDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn validate_library(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Path(id): Path<Uuid>,
    body: Option<Json<ValidateLibraryRequest>>,
) -> HttpResult<Json<ValidateLibraryResponseApiDto>> {
    immich_api_core::require_admin(&principal)?;
    require_permission(&principal, Permission::LibraryUpdate)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    if let Some(ref paths) = req.import_paths {
        validate_safe_import_paths(&state, paths)?;
    }
    let res = library_service(&state)
        .validate_paths(&principal, LibraryId::from_uuid(id), req.into())
        .await?;
    Ok(Json(res.into()))
}

fn validate_safe_import_paths(state: &AppState, paths: &[String]) -> immich_core::ApiResult<()> {
    let media_canon = std::fs::canonicalize(&state.config.app.media_location)
        .unwrap_or_else(|_| state.config.app.media_location.clone());
    for raw in paths {
        let p = std::path::Path::new(raw.trim());
        if p == std::path::Path::new("/") {
            return Err(immich_core::ApiError::Forbidden(
                "external library import path cannot be filesystem root".into(),
            ));
        }
        let canon = std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
        if canon == std::path::Path::new("/")
            || canon.starts_with(&media_canon)
            || media_canon.starts_with(&canon)
        {
            return Err(immich_core::ApiError::Forbidden(
                "external library import path cannot overlap server media_location".into(),
            ));
        }
    }
    Ok(())
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_libraries))
        .routes(routes!(create_library))
        .routes(routes!(get_library))
        .routes(routes!(update_library))
        .routes(routes!(delete_library))
        .routes(routes!(get_library_statistics))
        .routes(routes!(scan_library))
        .routes(routes!(validate_library))
}
