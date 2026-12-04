use crate::common::{
    decode_offset_cursor, encode_offset_cursor, fetch_assets_dtos_ordered,
};
use axum::extract::{Query, State};
use axum::Json;
use chrono::{DateTime, Utc};
use immich_ai::EmbeddingAndHybridSearchService;
use immich_api_core::{require_permission, AppState, AuthOrSharedLink, AuthUser, HttpResult};
use immich_core::dtos::{AssetResponseDto, PersonResponseDto, SearchAssetSectionDto, SearchResponseDto};
use immich_core::search::{
    BoolFilter, DateFilter, DateFilterNullable, EnumFilterAssetType, EnumFilterAssetVisibility,
    IdFilter, IdFilterNullable, IdsFilter, NumberFilter, NumberFilterNullable, SearchFilter,
    SearchFilterBranch, SearchOrder, StringFilter, StringFilterNullable, StringPatternFilter,
    StringSimilarityFilter,
};
use immich_core::{
    ApiError, ApiResult, AssetOrder, AssetType, AssetVisibility, EmbeddingSpaceId, Permission,
    PersonGroupId, SearchOrderField,
};
use immich_db::{compile_search_where, escape_like, search_asset_ids, AssetScope};
use immich_geo::{MapService, PlaceSearchResultDto, PlaceSource};
use serde::{Deserialize, Serialize};
use sqlx::{Postgres, QueryBuilder, Row};
use std::collections::HashMap;
use utoipa::{IntoParams, ToSchema};
use utoipa_axum::{router::OpenApiRouter, routes};
use uuid::Uuid;

const DEFAULT_SEARCH_SIZE: i64 = 250;
const MAX_SEARCH_SIZE: i64 = 1000;

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MetadataSearchRequest {
    // Search v2 structured fields
    pub filter: Option<SearchFilter>,
    pub order_by: Option<SearchOrder>,
    pub cursor: Option<String>,

    // Shared pagination
    pub size: Option<i64>,
    pub page: Option<i64>,

    // Legacy v3.4.2 flat fields (mutually exclusive with `filter`)
    pub id: Option<Uuid>,
    pub library_id: Option<Uuid>,
    #[serde(rename = "type")]
    pub asset_type: Option<AssetType>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub is_motion: Option<bool>,
    pub is_offline: Option<bool>,
    pub is_encoded: Option<bool>,
    pub is_trashed: Option<bool>,
    pub is_not_in_album: Option<bool>,
    pub with_deleted: Option<bool>,
    pub with_archived: Option<bool>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub make: Option<String>,
    pub model: Option<String>,
    pub lens_model: Option<String>,
    pub description: Option<String>,
    pub original_file_name: Option<String>,
    pub original_path: Option<String>,
    pub ocr: Option<String>,
    pub rating: Option<i16>,
    pub checksum: Option<String>,
    pub taken_after: Option<DateTime<Utc>>,
    pub taken_before: Option<DateTime<Utc>>,
    pub created_after: Option<DateTime<Utc>>,
    pub created_before: Option<DateTime<Utc>>,
    pub updated_after: Option<DateTime<Utc>>,
    pub updated_before: Option<DateTime<Utc>>,
    pub trashed_after: Option<DateTime<Utc>>,
    pub trashed_before: Option<DateTime<Utc>>,
    pub person_ids: Option<Vec<Uuid>>,
    pub tag_ids: Option<Vec<Uuid>>,
    pub album_ids: Option<Vec<Uuid>>,
    pub order: Option<AssetOrder>,
}

impl MetadataSearchRequest {
    fn has_legacy_fields(&self) -> bool {
        self.id.is_some()
            || self.library_id.is_some()
            || self.asset_type.is_some()
            || self.visibility.is_some()
            || self.is_favorite.is_some()
            || self.is_motion.is_some()
            || self.is_offline.is_some()
            || self.is_encoded.is_some()
            || self.is_trashed.is_some()
            || self.is_not_in_album.is_some()
            || self.with_deleted.is_some()
            || self.with_archived.is_some()
            || self.city.is_some()
            || self.state.is_some()
            || self.country.is_some()
            || self.make.is_some()
            || self.model.is_some()
            || self.lens_model.is_some()
            || self.description.is_some()
            || self.original_file_name.is_some()
            || self.original_path.is_some()
            || self.ocr.is_some()
            || self.rating.is_some()
            || self.checksum.is_some()
            || self.taken_after.is_some()
            || self.taken_before.is_some()
            || self.created_after.is_some()
            || self.created_before.is_some()
            || self.updated_after.is_some()
            || self.updated_before.is_some()
            || self.trashed_after.is_some()
            || self.trashed_before.is_some()
            || self.person_ids.is_some()
            || self.tag_ids.is_some()
            || self.album_ids.is_some()
    }

    fn into_filter_and_order(self) -> ApiResult<(SearchFilter, SearchOrder, i64, i64)> {
        if self.filter.is_some() && self.has_legacy_fields() {
            return Err(ApiError::BadRequest(
                "cannot combine structured 'filter' with legacy flat search fields".into(),
            ));
        }
        if self.order_by.is_some() && self.order.is_some() {
            return Err(ApiError::BadRequest(
                "cannot combine 'orderBy' with legacy 'order'".into(),
            ));
        }
        if self.filter.is_some() && self.order.is_some() {
            return Err(ApiError::BadRequest(
                "cannot combine structured 'filter' with legacy 'order'; use 'orderBy'".into(),
            ));
        }
        if self.cursor.is_some() && self.page.is_some() {
            return Err(ApiError::BadRequest(
                "cannot combine 'cursor' with legacy 'page'".into(),
            ));
        }

        let size = self
            .size
            .unwrap_or(DEFAULT_SEARCH_SIZE)
            .clamp(1, MAX_SEARCH_SIZE);
        let offset = if let Some(ref c) = self.cursor {
            decode_offset_cursor(c)?
        } else if let Some(p) = self.page {
            if p < 1 {
                return Err(ApiError::BadRequest("page must be >= 1".into()));
            }
            (p - 1).saturating_mul(size)
        } else {
            0
        };

        if let Some(filter) = self.filter {
            let order = self.order_by.unwrap_or_default();
            return Ok((filter, order, size, offset));
        }

        let order = self.order_by.unwrap_or(SearchOrder {
            field: SearchOrderField::FileCreatedAt,
            direction: self.order.unwrap_or(AssetOrder::Desc),
        });

        let mut root = SearchFilterBranch {
            id: self.id.map(|id| IdFilter {
                eq: Some(id),
                ne: None,
            }),
            library_id: self.library_id.map(|lid| IdFilterNullable {
                eq: Some(Some(lid)),
                ne: None,
            }),
            asset_type: self.asset_type.map(|t| EnumFilterAssetType {
                eq: Some(t),
                ..Default::default()
            }),
            visibility: self.visibility.map(|v| EnumFilterAssetVisibility {
                eq: Some(v),
                ..Default::default()
            }),
            is_favorite: self.is_favorite.map(|eq| BoolFilter { eq }),
            is_motion: self.is_motion.map(|eq| BoolFilter { eq }),
            is_offline: self.is_offline.map(|eq| BoolFilter { eq }),
            is_encoded: self.is_encoded.map(|eq| BoolFilter { eq }),
            has_albums: self.is_not_in_album.map(|not_in| BoolFilter { eq: !not_in }),
            city: self.city.map(|c| StringFilterNullable {
                eq: Some(Some(c)),
                ..Default::default()
            }),
            state: self.state.map(|s| StringFilterNullable {
                eq: Some(Some(s)),
                ..Default::default()
            }),
            country: self.country.map(|c| StringFilterNullable {
                eq: Some(Some(c)),
                ..Default::default()
            }),
            make: self.make.map(|m| StringFilterNullable {
                eq: Some(Some(m)),
                ..Default::default()
            }),
            model: self.model.map(|m| StringFilterNullable {
                eq: Some(Some(m)),
                ..Default::default()
            }),
            lens_model: self.lens_model.map(|l| StringFilterNullable {
                eq: Some(Some(l)),
                ..Default::default()
            }),
            description: self.description.map(|d| StringPatternFilter {
                like: Some(d),
                ..Default::default()
            }),
            original_file_name: self.original_file_name.map(|n| StringPatternFilter {
                like: Some(n),
                ..Default::default()
            }),
            original_path: self.original_path.map(|p| StringPatternFilter {
                like: Some(p),
                ..Default::default()
            }),
            ocr: self.ocr.map(|m| StringSimilarityFilter { matches: m }),
            rating: self.rating.map(|r| NumberFilterNullable {
                eq: Some(Some(f64::from(r))),
                ..Default::default()
            }),
            checksum: self.checksum.map(|c| StringFilter {
                eq: Some(c),
                ..Default::default()
            }),
            person_ids: self.person_ids.map(|ids| IdsFilter {
                all: Some(ids),
                ..Default::default()
            }),
            tag_ids: self.tag_ids.map(|ids| IdsFilter {
                all: Some(ids),
                ..Default::default()
            }),
            album_ids: self.album_ids.map(|ids| IdsFilter {
                any: Some(ids),
                ..Default::default()
            }),
            ..Default::default()
        };

        if root.visibility.is_none() && self.with_archived == Some(false) {
            root.visibility = Some(EnumFilterAssetVisibility {
                eq: Some(AssetVisibility::Timeline),
                ..Default::default()
            });
        }

        if self.taken_after.is_some() || self.taken_before.is_some() {
            root.taken_at = Some(DateFilter {
                gte: self.taken_after,
                lte: self.taken_before,
                ..Default::default()
            });
        }
        if self.created_after.is_some() || self.created_before.is_some() {
            root.created_at = Some(DateFilter {
                gte: self.created_after,
                lte: self.created_before,
                ..Default::default()
            });
        }
        if self.updated_after.is_some() || self.updated_before.is_some() {
            root.updated_at = Some(DateFilter {
                gte: self.updated_after,
                lte: self.updated_before,
                ..Default::default()
            });
        }

        if self.trashed_after.is_some() || self.trashed_before.is_some() {
            root.trashed_at = Some(DateFilterNullable {
                gte: self.trashed_after,
                lte: self.trashed_before,
                ..Default::default()
            });
        } else if self.is_trashed == Some(true) {
            root.trashed_at = Some(DateFilterNullable {
                ne: Some(None),
                ..Default::default()
            });
        } else if self.is_trashed == Some(false) || self.with_deleted != Some(true) {
            root.trashed_at = Some(DateFilterNullable {
                eq: Some(None),
                ..Default::default()
            });
        }

        Ok((SearchFilter { root, or: None }, order, size, offset))
    }
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SmartSearchRequest {
    #[serde(alias = "queryText")]
    pub query: String,
    pub filter: Option<SearchFilter>,
    pub space_id: Option<EmbeddingSpaceId>,
    pub size: Option<i64>,
    pub page: Option<i64>,
    pub cursor: Option<String>,

    // Optional legacy flat fields (mutually exclusive with `filter`)
    pub library_id: Option<Uuid>,
    #[serde(rename = "type")]
    pub asset_type: Option<AssetType>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub taken_after: Option<DateTime<Utc>>,
    pub taken_before: Option<DateTime<Utc>>,
    pub person_ids: Option<Vec<Uuid>>,
    pub tag_ids: Option<Vec<Uuid>>,
    pub album_ids: Option<Vec<Uuid>>,
}

impl SmartSearchRequest {
    fn has_legacy_fields(&self) -> bool {
        self.library_id.is_some()
            || self.asset_type.is_some()
            || self.visibility.is_some()
            || self.is_favorite.is_some()
            || self.city.is_some()
            || self.state.is_some()
            || self.country.is_some()
            || self.taken_after.is_some()
            || self.taken_before.is_some()
            || self.person_ids.is_some()
            || self.tag_ids.is_some()
            || self.album_ids.is_some()
    }

    fn into_parts(self) -> ApiResult<(String, SearchFilter, Option<EmbeddingSpaceId>, i64, i64)> {
        if self.filter.is_some() && self.has_legacy_fields() {
            return Err(ApiError::BadRequest(
                "cannot combine structured 'filter' with legacy flat search fields".into(),
            ));
        }
        if self.cursor.is_some() && self.page.is_some() {
            return Err(ApiError::BadRequest(
                "cannot combine 'cursor' with legacy 'page'".into(),
            ));
        }

        let size = self
            .size
            .unwrap_or(DEFAULT_SEARCH_SIZE)
            .clamp(1, MAX_SEARCH_SIZE);
        let offset = if let Some(ref c) = self.cursor {
            decode_offset_cursor(c)?
        } else if let Some(p) = self.page {
            if p < 1 {
                return Err(ApiError::BadRequest("page must be >= 1".into()));
            }
            (p - 1).saturating_mul(size)
        } else {
            0
        };

        let filter = if let Some(f) = self.filter {
            f
        } else {
            let mut root = SearchFilterBranch {
                library_id: self.library_id.map(|lid| IdFilterNullable {
                    eq: Some(Some(lid)),
                    ne: None,
                }),
                asset_type: self.asset_type.map(|t| EnumFilterAssetType {
                    eq: Some(t),
                    ..Default::default()
                }),
                visibility: self.visibility.map(|v| EnumFilterAssetVisibility {
                    eq: Some(v),
                    ..Default::default()
                }),
                is_favorite: self.is_favorite.map(|eq| BoolFilter { eq }),
                city: self.city.map(|c| StringFilterNullable {
                    eq: Some(Some(c)),
                    ..Default::default()
                }),
                state: self.state.map(|s| StringFilterNullable {
                    eq: Some(Some(s)),
                    ..Default::default()
                }),
                country: self.country.map(|c| StringFilterNullable {
                    eq: Some(Some(c)),
                    ..Default::default()
                }),
                person_ids: self.person_ids.map(|ids| IdsFilter {
                    all: Some(ids),
                    ..Default::default()
                }),
                tag_ids: self.tag_ids.map(|ids| IdsFilter {
                    all: Some(ids),
                    ..Default::default()
                }),
                album_ids: self.album_ids.map(|ids| IdsFilter {
                    any: Some(ids),
                    ..Default::default()
                }),
                trashed_at: Some(DateFilterNullable {
                    eq: Some(None),
                    ..Default::default()
                }),
                ..Default::default()
            };
            if self.taken_after.is_some() || self.taken_before.is_some() {
                root.taken_at = Some(DateFilter {
                    gte: self.taken_after,
                    lte: self.taken_before,
                    ..Default::default()
                });
            }
            SearchFilter { root, or: None }
        };

        Ok((self.query, filter, self.space_id, size, offset))
    }
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchStatisticsRequest {
    pub filter: Option<SearchFilter>,
    pub library_id: Option<Uuid>,
    #[serde(rename = "type")]
    pub asset_type: Option<AssetType>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub is_trashed: Option<bool>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub album_ids: Option<Vec<Uuid>>,
    pub person_ids: Option<Vec<Uuid>>,
    pub tag_ids: Option<Vec<Uuid>>,
}

impl SearchStatisticsRequest {
    fn into_filter(self) -> ApiResult<SearchFilter> {
        let meta = MetadataSearchRequest {
            filter: self.filter,
            library_id: self.library_id,
            asset_type: self.asset_type,
            visibility: self.visibility,
            is_favorite: self.is_favorite,
            is_trashed: self.is_trashed,
            city: self.city,
            state: self.state,
            country: self.country,
            album_ids: self.album_ids,
            person_ids: self.person_ids,
            tag_ids: self.tag_ids,
            ..Default::default()
        };
        let (filter, _, _, _) = meta.into_filter_and_order()?;
        Ok(filter)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchStatisticsResponseDto {
    pub total: i64,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RandomSearchRequest {
    pub size: Option<i64>,
    pub filter: Option<SearchFilter>,
    pub library_id: Option<Uuid>,
    #[serde(rename = "type")]
    pub asset_type: Option<AssetType>,
    pub visibility: Option<AssetVisibility>,
    pub is_favorite: Option<bool>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub album_ids: Option<Vec<Uuid>>,
    pub person_ids: Option<Vec<Uuid>>,
    pub tag_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, Default, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct LargeAssetsSearchRequest {
    pub min_file_size: Option<i64>,
    pub size: Option<i64>,
    pub with_deleted: Option<bool>,
    pub with_archived: Option<bool>,
    #[serde(rename = "type")]
    pub asset_type: Option<AssetType>,
    pub library_id: Option<Uuid>,
    pub album_ids: Option<Vec<Uuid>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchExploreItemDto {
    pub value: String,
    pub data: AssetResponseDto,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchExploreResponseDto {
    pub field_name: String,
    pub items: Vec<SearchExploreItemDto>,
}

#[derive(Debug, Clone, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SearchPersonParams {
    pub name: String,
    #[serde(default)]
    pub with_hidden: bool,
}

#[derive(Debug, Clone, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SearchPlacesParams {
    pub name: Option<String>,
    pub q: Option<String>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PlaceSourceApi {
    AdminPlace,
    Poi,
}

impl From<PlaceSource> for PlaceSourceApi {
    fn from(s: PlaceSource) -> Self {
        match s {
            PlaceSource::AdminPlace => Self::AdminPlace,
            PlaceSource::Poi => Self::Poi,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PlaceSearchResultApiDto {
    pub source: PlaceSourceApi,
    pub id: String,
    pub name: String,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
    pub country_code: Option<String>,
    pub category: Option<String>,
    pub latitude: f64,
    pub longitude: f64,
    pub similarity: f32,
}

impl From<PlaceSearchResultDto> for PlaceSearchResultApiDto {
    fn from(p: PlaceSearchResultDto) -> Self {
        Self {
            source: p.source.into(),
            id: p.id,
            name: p.name,
            city: p.city,
            state: p.state,
            country: p.country,
            country_code: p.country_code,
            category: p.category,
            latitude: p.latitude,
            longitude: p.longitude,
            similarity: p.similarity,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
pub enum SearchSuggestionType {
    #[serde(rename = "country")]
    Country,
    #[serde(rename = "state")]
    State,
    #[serde(rename = "city")]
    City,
    #[serde(rename = "camera-make")]
    CameraMake,
    #[serde(rename = "camera-model")]
    CameraModel,
    #[serde(rename = "camera-lens-model")]
    CameraLensModel,
}

#[derive(Debug, Clone, Deserialize, IntoParams, ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SearchSuggestionsParams {
    #[serde(rename = "type")]
    pub suggestion_type: SearchSuggestionType,
    pub country: Option<String>,
    pub state: Option<String>,
    pub city: Option<String>,
    pub make: Option<String>,
    pub model: Option<String>,
    #[serde(default)]
    pub include_null: bool,
}

#[utoipa::path(
    post,
    path = "/search/metadata",
    tag = "Search",
    request_body = MetadataSearchRequest,
    responses(
        (status = 200, description = "Search asset metadata (v2 AST or legacy flat)", body = SearchResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_metadata(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Json(req): Json<MetadataSearchRequest>,
) -> HttpResult<Json<SearchResponseDto>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::AssetRead)?;
    }

    let (filter, order, size, offset) = req.into_filter_and_order()?;
    let scope = AssetScope::resolve(&state.db, &principal, &filter, state.now(), true).await?;

    let mut count_qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT COUNT(*)::bigint FROM assets a LEFT JOIN asset_exif e ON e.asset_id = a.id WHERE ",
    );
    compile_search_where(&filter, &scope, &mut count_qb)?;
    let total: i64 = count_qb
        .build_query_scalar()
        .fetch_one(state.db.pool())
        .await?;

    let ids = search_asset_ids(&state.db, &filter, &scope, &order, size, offset).await?;
    let items = fetch_assets_dtos_ordered(state.db.pool(), &ids, principal.show_exif()).await?;

    let next_offset = offset + items.len() as i64;
    let has_more = next_offset < total;
    let next_cursor = has_more.then(|| encode_offset_cursor(next_offset));
    let next_page = has_more.then(|| ((offset / size) + 2).to_string());

    Ok(Json(SearchResponseDto {
        assets: SearchAssetSectionDto {
            total,
            count: items.len(),
            items,
            next_page,
            next_cursor,
        },
    }))
}

#[utoipa::path(
    post,
    path = "/search/smart",
    tag = "Search",
    request_body = SmartSearchRequest,
    responses(
        (status = 200, description = "Hybrid dense CLIP + lexical RRF search", body = SearchResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_smart(
    AuthOrSharedLink(principal): AuthOrSharedLink,
    State(state): State<AppState>,
    Json(req): Json<SmartSearchRequest>,
) -> HttpResult<Json<SearchResponseDto>> {
    if !principal.is_shared_link() {
        require_permission(&principal, Permission::AssetRead)?;
    }

    let (query_text, filter, space_id, size, offset) = req.into_parts()?;
    let fetch_limit = (size + 1).min(MAX_SEARCH_SIZE);
    let svc = EmbeddingAndHybridSearchService::new(state.db.clone(), state.ml.clone());
    let hits = svc
        .hybrid_smart_search(
            &principal,
            &query_text,
            &filter,
            space_id,
            fetch_limit,
            offset,
            state.now(),
        )
        .await?;

    let has_more = hits.len() > size as usize;
    let page_hits: Vec<Uuid> = hits
        .into_iter()
        .take(size as usize)
        .map(|(aid, _score)| aid.into_inner())
        .collect();
    let items =
        fetch_assets_dtos_ordered(state.db.pool(), &page_hits, principal.show_exif()).await?;

    let next_offset = offset + items.len() as i64;
    let total = if has_more {
        next_offset + 1
    } else {
        next_offset
    };
    let next_cursor = has_more.then(|| encode_offset_cursor(next_offset));
    let next_page = has_more.then(|| ((offset / size) + 2).to_string());

    Ok(Json(SearchResponseDto {
        assets: SearchAssetSectionDto {
            total,
            count: items.len(),
            items,
            next_page,
            next_cursor,
        },
    }))
}

#[utoipa::path(
    post,
    path = "/search/statistics",
    tag = "Search",
    request_body = SearchStatisticsRequest,
    responses(
        (status = 200, description = "Asset search count statistics", body = SearchStatisticsResponseDto),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_statistics(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Json(req): Json<SearchStatisticsRequest>,
) -> HttpResult<Json<SearchStatisticsResponseDto>> {
    require_permission(&principal, Permission::AssetStatistics)?;
    let filter = req.into_filter()?;
    let scope = AssetScope::resolve(&state.db, &principal, &filter, state.now(), true).await?;

    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT COUNT(*)::bigint FROM assets a LEFT JOIN asset_exif e ON e.asset_id = a.id WHERE ",
    );
    compile_search_where(&filter, &scope, &mut qb)?;
    let total: i64 = qb.build_query_scalar().fetch_one(state.db.pool()).await?;

    Ok(Json(SearchStatisticsResponseDto { total }))
}

#[utoipa::path(
    post,
    path = "/search/random",
    tag = "Search",
    request_body(content = Option<RandomSearchRequest>, description = "Random asset search options"),
    responses(
        (status = 200, description = "Random matching assets", body = Vec<AssetResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_random(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    body: Option<Json<RandomSearchRequest>>,
) -> HttpResult<Json<Vec<AssetResponseDto>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let meta = MetadataSearchRequest {
        filter: req.filter,
        size: req.size,
        library_id: req.library_id,
        asset_type: req.asset_type,
        visibility: req.visibility,
        is_favorite: req.is_favorite,
        city: req.city,
        state: req.state,
        country: req.country,
        album_ids: req.album_ids,
        person_ids: req.person_ids,
        tag_ids: req.tag_ids,
        ..Default::default()
    };
    let (filter, _order, size, _offset) = meta.into_filter_and_order()?;
    let scope = AssetScope::resolve(&state.db, &principal, &filter, state.now(), true).await?;

    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
        "SELECT a.id FROM assets a LEFT JOIN asset_exif e ON e.asset_id = a.id WHERE ",
    );
    compile_search_where(&filter, &scope, &mut qb)?;
    qb.push(" ORDER BY random() LIMIT ").push_bind(size);

    let ids: Vec<Uuid> = qb.build_query_scalar().fetch_all(state.db.pool()).await?;
    let items = fetch_assets_dtos_ordered(state.db.pool(), &ids, principal.show_exif()).await?;
    Ok(Json(items))
}

#[utoipa::path(
    post,
    path = "/search/large-assets",
    tag = "Search",
    request_body(content = Option<LargeAssetsSearchRequest>, description = "Large assets filter"),
    responses(
        (status = 200, description = "Largest assets ordered by file size descending", body = Vec<AssetResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_large_assets(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    body: Option<Json<LargeAssetsSearchRequest>>,
) -> HttpResult<Json<Vec<AssetResponseDto>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let req = body.map(|b| b.0).unwrap_or_default();
    let size = req.size.unwrap_or(100).clamp(1, MAX_SEARCH_SIZE);

    let mut root = SearchFilterBranch {
        library_id: req.library_id.map(|lid| IdFilterNullable {
            eq: Some(Some(lid)),
            ne: None,
        }),
        asset_type: req.asset_type.map(|t| EnumFilterAssetType {
            eq: Some(t),
            ..Default::default()
        }),
        album_ids: req.album_ids.map(|ids| IdsFilter {
            any: Some(ids),
            ..Default::default()
        }),
        ..Default::default()
    };
    if let Some(min_bytes) = req.min_file_size {
        if min_bytes < 0 {
            return Err(ApiError::BadRequest("minFileSize must be >= 0".into()).into());
        }
        root.file_size_in_bytes = Some(NumberFilter {
            gte: Some(min_bytes as f64),
            ..Default::default()
        });
    }
    if req.with_deleted != Some(true) {
        root.trashed_at = Some(DateFilterNullable {
            eq: Some(None),
            ..Default::default()
        });
    }
    if req.with_archived == Some(false) {
        root.visibility = Some(EnumFilterAssetVisibility {
            eq: Some(AssetVisibility::Timeline),
            ..Default::default()
        });
    }

    let filter = SearchFilter { root, or: None };
    let order = SearchOrder {
        field: SearchOrderField::FileSizeInBytes,
        direction: AssetOrder::Desc,
    };
    let scope = AssetScope::resolve(&state.db, &principal, &filter, state.now(), true).await?;
    let ids = search_asset_ids(&state.db, &filter, &scope, &order, size, 0).await?;
    let items = fetch_assets_dtos_ordered(state.db.pool(), &ids, principal.show_exif()).await?;
    Ok(Json(items))
}

#[utoipa::path(
    get,
    path = "/search/explore",
    tag = "Search",
    responses(
        (status = 200, description = "Explore buckets grouped by EXIF fields", body = Vec<SearchExploreResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_explore(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<SearchExploreResponseDto>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let owner_id = principal.user_id.into_inner();
    let fields: [(&str, &str); 5] = [
        ("exifInfo.country", "e.country"),
        ("exifInfo.state", "e.state"),
        ("exifInfo.city", "e.city"),
        ("exifInfo.make", "e.make"),
        ("exifInfo.model", "e.model"),
    ];

    let mut raw_groups: Vec<(&'static str, Vec<(String, Uuid)>)> = Vec::with_capacity(fields.len());
    let mut all_asset_ids = Vec::new();

    for &(field_name, col) in &fields {
        let sql = format!(
            "SELECT DISTINCT ON ({col}) {col} AS val, a.id AS asset_id
               FROM assets a
               JOIN asset_exif e ON e.asset_id = a.id
              WHERE a.owner_id = $1
                AND a.status = 'active'
                AND a.deleted_at IS NULL
                AND a.visibility = 'timeline'
                AND {col} IS NOT NULL
                AND btrim({col}) <> ''
              ORDER BY {col} ASC, a.local_date_time DESC, a.id DESC
              LIMIT 12"
        );
        let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
            .bind(owner_id)
            .fetch_all(state.db.pool())
            .await?;

        let mut pairs = Vec::with_capacity(rows.len());
        for r in rows {
            let val: String = r.get("val");
            let aid: Uuid = r.get("asset_id");
            all_asset_ids.push(aid);
            pairs.push((val, aid));
        }
        if !pairs.is_empty() {
            raw_groups.push((field_name, pairs));
        }
    }

    let hydrated =
        fetch_assets_dtos_ordered(state.db.pool(), &all_asset_ids, principal.show_exif()).await?;
    let by_id: HashMap<Uuid, AssetResponseDto> = hydrated
        .into_iter()
        .map(|a| (a.id.into_inner(), a))
        .collect();

    let out = raw_groups
        .into_iter()
        .map(|(field_name, pairs)| SearchExploreResponseDto {
            field_name: field_name.to_string(),
            items: pairs
                .into_iter()
                .filter_map(|(value, aid)| {
                    by_id
                        .get(&aid)
                        .cloned()
                        .map(|data| SearchExploreItemDto { value, data })
                })
                .collect(),
        })
        .collect();

    Ok(Json(out))
}

#[utoipa::path(
    get,
    path = "/search/person",
    tag = "Search",
    params(SearchPersonParams),
    responses(
        (status = 200, description = "Search people by name", body = Vec<PersonResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_person(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<SearchPersonParams>,
) -> HttpResult<Json<Vec<PersonResponseDto>>> {
    require_permission(&principal, Permission::PersonRead)?;
    let trimmed = params.name.trim();
    if trimmed.is_empty() {
        return Ok(Json(Vec::new()));
    }

    let like_pat = format!("%{}%", escape_like(trimmed));
    let rows = sqlx::query(
        "SELECT person_group_id, name, birth_date, thumbnail_path, is_hidden, is_favorite, color, updated_at,
                GREATEST(
                    similarity(public.f_unaccent(name), public.f_unaccent($2)),
                    CASE WHEN public.f_unaccent(name) ILIKE public.f_unaccent($3) ESCAPE '\\' THEN 0.55::real ELSE 0.0::real END
                ) AS sim
           FROM person_profiles
          WHERE owner_id = $1
            AND ($4 OR is_hidden = false)
            AND (
                public.f_unaccent(name) ILIKE public.f_unaccent($3) ESCAPE '\\'
                OR public.f_unaccent(name) % public.f_unaccent($2)
            )
          ORDER BY sim DESC, is_favorite DESC, name ASC
          LIMIT 50",
    )
    .bind(principal.user_id.into_inner())
    .bind(trimmed)
    .bind(&like_pat)
    .bind(params.with_hidden)
    .fetch_all(state.db.pool())
    .await?;

    let people = rows
        .into_iter()
        .map(|r| PersonResponseDto {
            id: PersonGroupId::from_uuid(r.get("person_group_id")),
            name: r.get("name"),
            birth_date: r.get("birth_date"),
            thumbnail_path: r.get("thumbnail_path"),
            is_hidden: r.get("is_hidden"),
            is_favorite: r.get("is_favorite"),
            color: r.get("color"),
            updated_at: r.get("updated_at"),
        })
        .collect();

    Ok(Json(people))
}

#[utoipa::path(
    get,
    path = "/search/places",
    tag = "Search",
    params(SearchPlacesParams),
    responses(
        (status = 200, description = "Search GeoNames admin places and POIs", body = Vec<PlaceSearchResultApiDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_places(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<SearchPlacesParams>,
) -> HttpResult<Json<Vec<PlaceSearchResultApiDto>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let query_str = params
        .name
        .or(params.q)
        .unwrap_or_default();
    let results = MapService::new(state.db.clone())
        .search_places(&query_str, params.limit.unwrap_or(20))
        .await?;
    Ok(Json(results.into_iter().map(Into::into).collect()))
}

#[utoipa::path(
    get,
    path = "/search/cities",
    tag = "Search",
    responses(
        (status = 200, description = "Representative asset per distinct city", body = Vec<AssetResponseDto>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_cities(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
) -> HttpResult<Json<Vec<AssetResponseDto>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let ids: Vec<Uuid> = sqlx::query_scalar(
        "SELECT DISTINCT ON (e.city, e.state, e.country) a.id
           FROM assets a
           JOIN asset_exif e ON e.asset_id = a.id
          WHERE a.owner_id = $1
            AND a.status = 'active'
            AND a.deleted_at IS NULL
            AND a.visibility <> 'locked'
            AND e.city IS NOT NULL
            AND btrim(e.city) <> ''
          ORDER BY e.city ASC, e.state ASC NULLS LAST, e.country ASC NULLS LAST, a.local_date_time DESC, a.id DESC
          LIMIT 500",
    )
    .bind(principal.user_id.into_inner())
    .fetch_all(state.db.pool())
    .await?;

    let items = fetch_assets_dtos_ordered(state.db.pool(), &ids, principal.show_exif()).await?;
    Ok(Json(items))
}

#[utoipa::path(
    get,
    path = "/search/suggestions",
    tag = "Search",
    params(SearchSuggestionsParams),
    responses(
        (status = 200, description = "Distinct EXIF field autocomplete suggestions", body = Vec<String>),
    ),
    security(("bearerAuth" = []), ("apiKeyAuth" = []))
)]
pub async fn search_suggestions(
    AuthUser(principal): AuthUser,
    State(state): State<AppState>,
    Query(params): Query<SearchSuggestionsParams>,
) -> HttpResult<Json<Vec<String>>> {
    require_permission(&principal, Permission::AssetRead)?;
    let col = match params.suggestion_type {
        SearchSuggestionType::Country => "e.country",
        SearchSuggestionType::State => "e.state",
        SearchSuggestionType::City => "e.city",
        SearchSuggestionType::CameraMake => "e.make",
        SearchSuggestionType::CameraModel => "e.model",
        SearchSuggestionType::CameraLensModel => "e.lens_model",
    };

    let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(format!(
        "SELECT DISTINCT {col} AS val \
           FROM asset_exif e \
           JOIN assets a ON a.id = e.asset_id \
          WHERE a.owner_id = "
    ));
    qb.push_bind(principal.user_id.into_inner());
    qb.push(" AND a.status <> 'deleted' AND a.deleted_at IS NULL AND a.visibility <> 'locked'");

    if !params.include_null {
        qb.push(format!(" AND {col} IS NOT NULL AND btrim({col}) <> ''"));
    }
    if let Some(ref country) = params.country {
        qb.push(" AND e.country = ").push_bind(country);
    }
    if let Some(ref st) = params.state {
        qb.push(" AND e.state = ").push_bind(st);
    }
    if let Some(ref city) = params.city {
        qb.push(" AND e.city = ").push_bind(city);
    }
    if let Some(ref make) = params.make {
        qb.push(" AND e.make = ").push_bind(make);
    }
    if let Some(ref model) = params.model {
        qb.push(" AND e.model = ").push_bind(model);
    }
    qb.push(format!(" ORDER BY {col} ASC NULLS LAST LIMIT 500"));

    let vals: Vec<Option<String>> = qb.build_query_scalar().fetch_all(state.db.pool()).await?;
    Ok(Json(
        vals.into_iter()
            .filter_map(|v| v.filter(|s| !s.is_empty() || params.include_null))
            .collect(),
    ))
}

pub fn router() -> OpenApiRouter<AppState> {
    OpenApiRouter::new()
        .routes(routes!(search_metadata))
        .routes(routes!(search_smart))
        .routes(routes!(search_statistics))
        .routes(routes!(search_random))
        .routes(routes!(search_large_assets))
        .routes(routes!(search_explore))
        .routes(routes!(search_person))
        .routes(routes!(search_places))
        .routes(routes!(search_cities))
        .routes(routes!(search_suggestions))
}
