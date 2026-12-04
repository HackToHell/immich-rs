use axum::extract::{Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::{AlbumId, ApiError, AssetId, Permission, ReverseGeocodeResult};
use immich_geo::{
    redact_for_principal, validate_coords, GeoBoundingBox, GeoDatasetImporter, GeoDatasetInfo,
    MapClusterDto, MapMarkerDto, MapMarkersQuery, MapService,
};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};

#[derive(Debug, Clone, Default, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct MapMarkersParams {
    pub is_favorite: Option<bool>,
    pub is_archived: Option<bool>,
    #[serde(default)]
    pub with_partners: bool,
    pub file_created_after: Option<DateTime<Utc>>,
    pub file_created_before: Option<DateTime<Utc>>,
    pub album_id: Option<AlbumId>,
    pub limit: Option<i64>,
    pub min_lat: Option<f64>,
    pub max_lat: Option<f64>,
    pub min_lon: Option<f64>,
    pub max_lon: Option<f64>,
}

#[derive(Debug, Clone, Default, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct MapClustersParams {
    pub zoom: Option<u8>,
    pub is_favorite: Option<bool>,
    pub is_archived: Option<bool>,
    #[serde(default)]
    pub with_partners: bool,
    pub file_created_after: Option<DateTime<Utc>>,
    pub file_created_before: Option<DateTime<Utc>>,
    pub album_id: Option<AlbumId>,
    pub min_lat: Option<f64>,
    pub max_lat: Option<f64>,
    pub min_lon: Option<f64>,
    pub max_lon: Option<f64>,
}

#[derive(Debug, Clone, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ReverseGeocodeParams {
    pub lat: f64,
    pub lon: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MapMarkerApiDto {
    pub id: AssetId,
    pub lat: f64,
    pub lon: f64,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
}

impl From<MapMarkerDto> for MapMarkerApiDto {
    fn from(m: MapMarkerDto) -> Self {
        Self {
            id: m.id,
            lat: m.lat,
            lon: m.lon,
            city: m.city,
            state: m.state,
            country: m.country,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MapClusterApiDto {
    pub lat: f64,
    pub lon: f64,
    pub count: i64,
    pub representative_asset_id: AssetId,
    pub geohash: String,
}

impl From<MapClusterDto> for MapClusterApiDto {
    fn from(c: MapClusterDto) -> Self {
        Self {
            lat: c.lat,
            lon: c.lon,
            count: c.count,
            representative_asset_id: c.representative_asset_id,
            geohash: c.geohash,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct GeoDatasetApiDto {
    pub name: String,
    pub version: String,
    pub license: String,
    pub imported_at: DateTime<Utc>,
    pub record_count: i64,
}

impl From<GeoDatasetInfo> for GeoDatasetApiDto {
    fn from(d: GeoDatasetInfo) -> Self {
        Self {
            name: d.name,
            version: d.version,
            license: d.license,
            imported_at: d.imported_at,
            record_count: d.record_count,
        }
    }
}

fn parse_bbox(
    min_lat: Option<f64>,
    max_lat: Option<f64>,
    min_lon: Option<f64>,
    max_lon: Option<f64>,
) -> Result<Option<GeoBoundingBox>, ApiError> {
    match (min_lat, max_lat, min_lon, max_lon) {
        (None, None, None, None) => Ok(None),
        (Some(min_lat), Some(max_lat), Some(min_lon), Some(max_lon)) => {
            let bbox = GeoBoundingBox {
                min_lat,
                max_lat,
                min_lon,
                max_lon,
            };
            bbox.validate()?;
            Ok(Some(bbox))
        }
        _ => Err(ApiError::BadRequest(
            "bounding box requires all four of minLat, maxLat, minLon, maxLon".into(),
        )),
    }
}

#[utoipa::path(
    get,
    path = "/map/markers",
    tag = "Map",
    params(MapMarkersParams),
    responses(
        (status = 200, description = "Map asset markers", body = Vec<MapMarkerApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn get_map_markers(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Query(params): Query<MapMarkersParams>,
) -> HttpResult<Json<Vec<MapMarkerApiDto>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::MapRead)?;
    }
    let bbox = parse_bbox(
        params.min_lat,
        params.max_lat,
        params.min_lon,
        params.max_lon,
    )?;
    let query = MapMarkersQuery {
        is_favorite: params.is_favorite,
        is_archived: params.is_archived,
        with_partners: params.with_partners,
        file_created_after: params.file_created_after,
        file_created_before: params.file_created_before,
        bbox,
        album_id: params.album_id,
        limit: params.limit,
    };
    let markers = MapService::new(state.db.clone())
        .get_map_markers_at(&principal, &query, state.now())
        .await?;
    Ok(Json(markers.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/map/reverse-geocode",
    tag = "Map",
    params(ReverseGeocodeParams),
    responses(
        (status = 200, description = "Reverse geocode lookup", body = Option<ReverseGeocodeResult>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn reverse_geocode(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Query(params): Query<ReverseGeocodeParams>,
) -> HttpResult<Json<Option<ReverseGeocodeResult>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::MapSearch)?;
    }
    validate_coords(params.lat, params.lon).map_err(ApiError::from)?;
    let result = state
        .geo
        .reverse_geocode(params.lat, params.lon)
        .await?
        .map(|loc| redact_for_principal(loc, &principal));
    Ok(Json(result))
}

#[utoipa::path(
    get,
    path = "/geo/v2/reverse",
    tag = "Geo v2",
    params(ReverseGeocodeParams),
    responses(
        (status = 200, description = "Reverse Geocoding v2 lookup", body = Option<ReverseGeocodeResult>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn geo_v2_reverse(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Query(params): Query<ReverseGeocodeParams>,
) -> HttpResult<Json<Option<ReverseGeocodeResult>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::MapSearch)?;
    }
    validate_coords(params.lat, params.lon).map_err(ApiError::from)?;
    let result = state
        .geo
        .reverse_geocode(params.lat, params.lon)
        .await?
        .map(|loc| redact_for_principal(loc, &principal));
    Ok(Json(result))
}

#[utoipa::path(
    get,
    path = "/geo/v2/clusters",
    tag = "Geo v2",
    params(MapClustersParams),
    responses(
        (status = 200, description = "Zoom-bucketed map clusters", body = Vec<MapClusterApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn geo_v2_clusters(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Query(params): Query<MapClustersParams>,
) -> HttpResult<Json<Vec<MapClusterApiDto>>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::MapRead)?;
    }
    let bbox = parse_bbox(
        params.min_lat,
        params.max_lat,
        params.min_lon,
        params.max_lon,
    )?;
    let query = MapMarkersQuery {
        is_favorite: params.is_favorite,
        is_archived: params.is_archived,
        with_partners: params.with_partners,
        file_created_after: params.file_created_after,
        file_created_before: params.file_created_before,
        bbox,
        album_id: params.album_id,
        limit: None,
    };
    let clusters = MapService::new(state.db.clone())
        .get_map_clusters_filtered(&principal, params.zoom.unwrap_or(4), &query, state.now())
        .await?;
    Ok(Json(clusters.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/geo/v2/datasets",
    tag = "Geo v2",
    responses(
        (status = 200, description = "Imported geodata dataset versions and provenance", body = Vec<GeoDatasetApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn geo_v2_datasets(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<GeoDatasetApiDto>>> {
    require_permission(&principal, Permission::MapRead)?;
    let datasets = GeoDatasetImporter::new(state.db.clone())
        .list_datasets()
        .await?;
    Ok(Json(datasets.into_iter().map(Into::into).collect()))
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(get_map_markers))
        .routes(routes!(reverse_geocode))
        .routes(routes!(geo_v2_reverse))
        .routes(routes!(geo_v2_clusters))
        .routes(routes!(geo_v2_datasets))
}
