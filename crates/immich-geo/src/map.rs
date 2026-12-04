use crate::models::{
    GeoBoundingBox, MapClusterDto, MapMarkerDto, MapMarkersQuery, PlaceSearchResultDto, PlaceSource,
};
use chrono::{DateTime, Utc};
use immich_core::domain_enums::AssetVisibility;
use immich_core::search::{BoolFilter, EnumFilterAssetVisibility, IdsFilter};
use immich_core::{ApiResult, AssetId, Principal, SearchFilter};
use immich_db::{compile_search_where, escape_like, AssetScope, Db};
use sqlx::{Postgres, QueryBuilder, Row};
use uuid::Uuid;

const DEFAULT_MARKERS_LIMIT: i64 = 50_000;
const MAX_MARKERS_LIMIT: i64 = 100_000;
const MAX_CLUSTERS_LIMIT: i64 = 10_000;

#[derive(Clone)]
pub struct MapService {
    db: Db,
}

impl MapService {
    pub fn new(db: Db) -> Self {
        Self { db }
    }

    pub async fn get_map_markers(
        &self,
        principal: &Principal,
        query: &MapMarkersQuery,
    ) -> ApiResult<Vec<MapMarkerDto>> {
        self.get_map_markers_at(principal, query, Utc::now()).await
    }

    pub async fn get_map_markers_at(
        &self,
        principal: &Principal,
        query: &MapMarkersQuery,
        now: DateTime<Utc>,
    ) -> ApiResult<Vec<MapMarkerDto>> {
        if let Some(bbox) = query.bbox {
            bbox.validate()?;
        }

        let filter = build_map_search_filter(principal, query);
        let scope = AssetScope::resolve(&self.db, principal, &filter, now, query.with_partners).await?;

        if !principal.show_exif() {
            return Ok(Vec::new());
        }

        let limit = query
            .limit
            .unwrap_or(DEFAULT_MARKERS_LIMIT)
            .clamp(1, MAX_MARKERS_LIMIT);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT a.id, e.latitude, e.longitude, e.city, e.state, e.country
             FROM assets a
             JOIN asset_exif e ON e.asset_id = a.id
             WHERE ",
        );

        compile_search_where(&filter, &scope, &mut qb)?;
        push_map_common_predicates(query, &mut qb);
        qb.push(" ORDER BY a.local_date_time DESC, a.id DESC LIMIT ")
            .push_bind(limit);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(MapMarkerDto {
                id: AssetId::from_uuid(row.try_get("id")?),
                lat: row.try_get("latitude")?,
                lon: row.try_get("longitude")?,
                city: row.try_get("city")?,
                state: row.try_get("state")?,
                country: row.try_get("country")?,
            });
        }
        Ok(out)
    }

    pub async fn get_map_clusters(
        &self,
        principal: &Principal,
        zoom: u8,
        bbox: Option<GeoBoundingBox>,
    ) -> ApiResult<Vec<MapClusterDto>> {
        let query = MapMarkersQuery {
            bbox,
            ..Default::default()
        };
        self.get_map_clusters_filtered(principal, zoom, &query, Utc::now())
            .await
    }

    pub async fn get_map_clusters_filtered(
        &self,
        principal: &Principal,
        zoom: u8,
        query: &MapMarkersQuery,
        now: DateTime<Utc>,
    ) -> ApiResult<Vec<MapClusterDto>> {
        if let Some(bbox) = query.bbox {
            bbox.validate()?;
        }

        let filter = build_map_search_filter(principal, query);
        let scope = AssetScope::resolve(&self.db, principal, &filter, now, query.with_partners).await?;

        if !principal.show_exif() {
            return Ok(Vec::new());
        }

        let z = i32::from(zoom.min(20));
        let denom = 2.0_f64.powi(z + 1);
        let cell_lat = (180.0 / denom).clamp(0.0002, 90.0);
        let cell_lon = (360.0 / denom).clamp(0.0002, 180.0);
        let gh_precision = ((usize::from(zoom) / 2) + 1).clamp(1, 10);

        let mut qb: QueryBuilder<Postgres> = QueryBuilder::new(
            "SELECT
                AVG(e.latitude) AS center_lat,
                AVG(e.longitude) AS center_lon,
                COUNT(*)::bigint AS asset_count,
                (ARRAY_AGG(a.id ORDER BY a.local_date_time DESC, a.id DESC))[1] AS rep_id
             FROM assets a
             JOIN asset_exif e ON e.asset_id = a.id
             WHERE ",
        );

        compile_search_where(&filter, &scope, &mut qb)?;
        push_map_common_predicates(query, &mut qb);
        qb.push(" GROUP BY FLOOR(e.latitude / ")
            .push_bind(cell_lat)
            .push(")::bigint, FLOOR(e.longitude / ")
            .push_bind(cell_lon)
            .push(")::bigint ORDER BY asset_count DESC, rep_id DESC LIMIT ")
            .push_bind(MAX_CLUSTERS_LIMIT);

        let rows = qb.build().fetch_all(self.db.pool()).await?;
        let mut clusters = Vec::with_capacity(rows.len());
        for row in rows {
            let lat: f64 = row.try_get("center_lat")?;
            let lon: f64 = row.try_get("center_lon")?;
            let count: i64 = row.try_get("asset_count")?;
            let rep_id: Uuid = row.try_get("rep_id")?;
            clusters.push(MapClusterDto {
                lat,
                lon,
                count,
                representative_asset_id: AssetId::from_uuid(rep_id),
                geohash: encode_geohash(lat, lon, gh_precision),
            });
        }
        Ok(clusters)
    }

    /// Trigram search across `geo_admin_places` and `geo_pois` using `public.f_unaccent`.
    pub async fn search_places(
        &self,
        query: &str,
        limit: i64,
    ) -> ApiResult<Vec<PlaceSearchResultDto>> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let clamped_limit = limit.clamp(1, 100);
        let like_pattern = format!("%{}%", escape_like(trimmed));

        let admin_rows = sqlx::query(
            "SELECT
                id,
                name,
                admin1_name,
                country_name,
                country_code,
                latitude,
                longitude,
                population,
                GREATEST(
                    similarity(public.f_unaccent(name), public.f_unaccent($1)),
                    word_similarity(public.f_unaccent($1), public.f_unaccent(name)),
                    similarity(public.f_unaccent(COALESCE(alternate_names, '')), public.f_unaccent($1)),
                    CASE
                        WHEN public.f_unaccent(name) ILIKE public.f_unaccent($2) ESCAPE '\\' THEN 0.55::real
                        ELSE 0.0::real
                    END
                )::real AS sim
             FROM geo_admin_places
             WHERE public.f_unaccent(name) % public.f_unaccent($1)
                OR public.f_unaccent($1) <% public.f_unaccent(name)
                OR public.f_unaccent(COALESCE(alternate_names, '')) % public.f_unaccent($1)
                OR public.f_unaccent(COALESCE(admin1_name, '')) % public.f_unaccent($1)
                OR public.f_unaccent(COALESCE(admin2_name, '')) % public.f_unaccent($1)
                OR public.f_unaccent(name) ILIKE public.f_unaccent($2) ESCAPE '\\'
             ORDER BY sim DESC, population DESC
             LIMIT $3",
        )
        .bind(trimmed)
        .bind(&like_pattern)
        .bind(clamped_limit)
        .fetch_all(self.db.pool())
        .await?;

        let poi_rows = sqlx::query(
            "SELECT
                id,
                name,
                city,
                country_code,
                category,
                latitude,
                longitude,
                importance,
                GREATEST(
                    similarity(public.f_unaccent(name), public.f_unaccent($1)),
                    word_similarity(public.f_unaccent($1), public.f_unaccent(name)),
                    CASE
                        WHEN public.f_unaccent(name) ILIKE public.f_unaccent($2) ESCAPE '\\' THEN 0.55::real
                        ELSE 0.0::real
                    END
                )::real AS sim
             FROM geo_pois
             WHERE public.f_unaccent(name) % public.f_unaccent($1)
                OR public.f_unaccent($1) <% public.f_unaccent(name)
                OR public.f_unaccent(name) ILIKE public.f_unaccent($2) ESCAPE '\\'
             ORDER BY sim DESC, importance DESC
             LIMIT $3",
        )
        .bind(trimmed)
        .bind(&like_pattern)
        .bind(clamped_limit)
        .fetch_all(self.db.pool())
        .await?;

        let mut results = Vec::with_capacity(admin_rows.len() + poi_rows.len());

        for row in admin_rows {
            let id: i64 = row.try_get("id")?;
            let name: String = row.try_get("name")?;
            let cc: String = row.try_get("country_code")?;
            results.push(PlaceSearchResultDto {
                source: PlaceSource::AdminPlace,
                id: id.to_string(),
                name: name.clone(),
                city: Some(name),
                state: row.try_get("admin1_name")?,
                country: row.try_get("country_name")?,
                country_code: Some(cc.trim().to_uppercase()),
                category: None,
                latitude: row.try_get("latitude")?,
                longitude: row.try_get("longitude")?,
                similarity: row.try_get("sim")?,
            });
        }

        for row in poi_rows {
            let id: Uuid = row.try_get("id")?;
            let cc: String = row.try_get("country_code")?;
            results.push(PlaceSearchResultDto {
                source: PlaceSource::Poi,
                id: id.to_string(),
                name: row.try_get("name")?,
                city: row.try_get("city")?,
                state: None,
                country: None,
                country_code: Some(cc.trim().to_uppercase()),
                category: row.try_get("category")?,
                latitude: row.try_get("latitude")?,
                longitude: row.try_get("longitude")?,
                similarity: row.try_get("sim")?,
            });
        }

        results.sort_by(|a, b| {
            b.similarity
                .partial_cmp(&a.similarity)
                .unwrap_or(std::cmp::Ordering::Equal)
                .then_with(|| a.name.cmp(&b.name))
        });
        results.truncate(clamped_limit as usize);
        Ok(results)
    }
}

fn build_map_search_filter(principal: &Principal, query: &MapMarkersQuery) -> SearchFilter {
    let mut filter = SearchFilter::default();
    filter.root.is_favorite = query.is_favorite.map(|eq| BoolFilter { eq });
    filter.root.visibility = Some(match query.is_archived {
        Some(true) => EnumFilterAssetVisibility {
            eq: Some(AssetVisibility::Archive),
            ..Default::default()
        },
        Some(false) => EnumFilterAssetVisibility {
            eq: Some(AssetVisibility::Timeline),
            ..Default::default()
        },
        None => EnumFilterAssetVisibility {
            in_list: Some(vec![AssetVisibility::Timeline, AssetVisibility::Archive]),
            ..Default::default()
        },
    });
    if let Some(album_id) = query.album_id {
        filter.root.album_ids = Some(IdsFilter {
            any: Some(vec![album_id.into_inner()]),
            ..Default::default()
        });
    } else if let Some(ref link) = principal.shared_link
        && let Some(aid) = link.album_id
    {
        filter.root.album_ids = Some(IdsFilter {
            any: Some(vec![aid.into_inner()]),
            ..Default::default()
        });
    }
    filter
}

fn push_map_common_predicates(query: &MapMarkersQuery, qb: &mut QueryBuilder<Postgres>) {
    qb.push(
        " AND a.status = 'active'
          AND a.deleted_at IS NULL
          AND a.visibility <> 'locked'
          AND e.latitude IS NOT NULL
          AND e.longitude IS NOT NULL
          AND e.latitude BETWEEN -90.0 AND 90.0
          AND e.longitude BETWEEN -180.0 AND 180.0",
    );

    if let Some(bbox) = query.bbox {
        qb.push(" AND e.latitude BETWEEN ")
            .push_bind(bbox.min_lat)
            .push(" AND ")
            .push_bind(bbox.max_lat);
        if bbox.min_lon <= bbox.max_lon {
            qb.push(" AND e.longitude BETWEEN ")
                .push_bind(bbox.min_lon)
                .push(" AND ")
                .push_bind(bbox.max_lon);
        } else {
            qb.push(" AND (e.longitude >= ")
                .push_bind(bbox.min_lon)
                .push(" OR e.longitude <= ")
                .push_bind(bbox.max_lon)
                .push(")");
        }
    }

    if let Some(after) = query.file_created_after {
        qb.push(" AND a.file_created_at >= ").push_bind(after);
    }
    if let Some(before) = query.file_created_before {
        qb.push(" AND a.file_created_at <= ").push_bind(before);
    }
}

const GEOHASH_BASE32: &[u8; 32] = b"0123456789bcdefghjkmnpqrstuvwxyz";

pub fn encode_geohash(lat: f64, lon: f64, precision: usize) -> String {
    let mut min_lat = -90.0;
    let mut max_lat = 90.0;
    let mut min_lon = -180.0;
    let mut max_lon = 180.0;
    let mut is_lon = true;
    let mut bit = 0u8;
    let mut ch = 0u8;
    let mut out = String::with_capacity(precision);

    while out.len() < precision {
        if is_lon {
            let mid = (min_lon + max_lon) / 2.0;
            if lon >= mid {
                ch |= 1 << (4 - bit);
                min_lon = mid;
            } else {
                max_lon = mid;
            }
        } else {
            let mid = (min_lat + max_lat) / 2.0;
            if lat >= mid {
                ch |= 1 << (4 - bit);
                min_lat = mid;
            } else {
                max_lat = mid;
            }
        }
        is_lon = !is_lon;
        if bit < 4 {
            bit += 1;
        } else {
            out.push(GEOHASH_BASE32[ch as usize] as char);
            bit = 0;
            ch = 0;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::encode_geohash;

    #[test]
    fn geohash_encodes_known_coordinate() {
        // Eiffel Tower (~48.8584, 2.2945) starts with u09tun
        let gh = encode_geohash(48.8584, 2.2945, 6);
        assert_eq!(gh, "u09tun");
    }
}
