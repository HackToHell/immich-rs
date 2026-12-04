use crate::access::{folder_view_service, timeline_service};
use crate::dtos::{
    FolderViewQuery, TimeBucketColumnarResponseDto, TimeBucketQueryParams, TimeBucketResponseDto,
    TimeBucketsQueryParams,
};
use axum::extract::{Query, State};
use axum::Json;
use immich_api_core::{AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::dtos::AssetResponseDto;

#[utoipa::path(
    get,
    path = "/timeline/buckets",
    operation_id = "getTimeBuckets",
    tag = "Timeline",
    params(TimeBucketsQueryParams),
    responses((status = 200, description = "Monthly timeline buckets", body = Vec<TimeBucketResponseDto>))
)]
pub async fn get_time_buckets(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<TimeBucketsQueryParams>,
) -> HttpResult<Json<Vec<TimeBucketResponseDto>>> {
    let buckets = timeline_service(&state)
        .get_time_buckets(&principal, query.into())
        .await?;
    Ok(Json(buckets.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/timeline/bucket",
    operation_id = "getTimeBucket",
    tag = "Timeline",
    params(TimeBucketQueryParams),
    responses((status = 200, description = "Columnar timeline bucket", body = TimeBucketColumnarResponseDto))
)]
pub async fn get_time_bucket(
    State(state): State<AppState>,
    AuthOrSharedLink(principal): AuthOrSharedLink,
    Query(query): Query<TimeBucketQueryParams>,
) -> HttpResult<Json<TimeBucketColumnarResponseDto>> {
    let bucket = timeline_service(&state)
        .get_time_bucket(&principal, query.into())
        .await?;
    Ok(Json(bucket.into()))
}

#[utoipa::path(
    get,
    path = "/view/folder/unique-paths",
    operation_id = "getUniqueOriginalPaths",
    tag = "Views",
    responses((status = 200, description = "Unique original folder paths", body = Vec<String>))
)]
pub async fn get_unique_original_paths(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
) -> HttpResult<Json<Vec<String>>> {
    let paths = folder_view_service(&state)
        .get_unique_original_paths(&principal)
        .await?;
    Ok(Json(paths))
}

#[utoipa::path(
    get,
    path = "/view/folder",
    operation_id = "getAssetsByOriginalPath",
    tag = "Views",
    params(FolderViewQuery),
    responses((status = 200, description = "Assets in folder", body = Vec<AssetResponseDto>))
)]
pub async fn get_assets_by_original_path(
    State(state): State<AppState>,
    AuthUser(principal): AuthUser,
    Query(query): Query<FolderViewQuery>,
) -> HttpResult<Json<Vec<AssetResponseDto>>> {
    let assets = folder_view_service(&state)
        .get_assets_by_original_path(&principal, &query.path)
        .await?;
    Ok(Json(assets))
}
