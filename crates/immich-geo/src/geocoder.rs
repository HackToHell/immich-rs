use crate::error::GeoError;
use crate::models::{AdminPlace, AssetLocationRecord, GeoAddressMatch, GeoPoiMatch};
use async_trait::async_trait;
use dashmap::DashMap;
use immich_config::ConfigHandle;
use immich_core::{ApiResult, AssetId, GeoResolver, Principal, ReverseGeocodeResult};
use immich_db::Db;
use rstar::{PointDistance, RTree, RTreeObject, AABB};
use sqlx::Row;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};

const EARTH_RADIUS_M: f64 = 6_371_000.0;
const ADMIN_MAX_DISTANCE_M: f64 = 50_000.0;
const ADDRESS_RADIUS_M: f64 = 75.0;
const MIN_POI_SEARCH_BOX_M: f64 = 5_000.0;
const MIN_POI_RADIUS_M: f64 = 150.0;

#[derive(Debug, Clone)]
struct AdminPlaceNode {
    unit_xyz: [f64; 3],
    place: AdminPlace,
}

impl RTreeObject for AdminPlaceNode {
    type Envelope = AABB<[f64; 3]>;

    fn envelope(&self) -> Self::Envelope {
        AABB::from_point(self.unit_xyz)
    }
}

impl PointDistance for AdminPlaceNode {
    fn distance_2(&self, point: &[f64; 3]) -> f64 {
        let dx = self.unit_xyz[0] - point[0];
        let dy = self.unit_xyz[1] - point[1];
        let dz = self.unit_xyz[2] - point[2];
        dx * dx + dy * dy + dz * dz
    }
}

#[derive(Default)]
struct AdminIndexState {
    loaded: bool,
    tree: RTree<AdminPlaceNode>,
    max_poi_radius_m: f64,
}

#[derive(Clone)]
pub struct ReverseGeocoderV2 {
    db: Db,
    config: Option<ConfigHandle>,
    admin_index: Arc<RwLock<AdminIndexState>>,
    reload_lock: Arc<Mutex<()>>,
    dataset_versions: Arc<DashMap<String, String>>,
    country_names: Arc<DashMap<String, String>>,
}

impl ReverseGeocoderV2 {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            config: None,
            admin_index: Arc::new(RwLock::new(AdminIndexState {
                loaded: false,
                tree: RTree::new(),
                max_poi_radius_m: MIN_POI_SEARCH_BOX_M,
            })),
            reload_lock: Arc::new(Mutex::new(())),
            dataset_versions: Arc::new(DashMap::new()),
            country_names: Arc::new(DashMap::new()),
        }
    }

    pub fn with_config(db: Db, config: ConfigHandle) -> Self {
        let mut me = Self::new(db);
        me.config = Some(config);
        me
    }

    /// Explicitly load or reload the compact in-memory `rstar::RTree` from `geo_admin_places`,
    /// along with `geo_datasets` provenance versions, country names, and max POI radius.
    pub async fn reload_admin_index(&self) -> ApiResult<usize> {
        let _guard = self.reload_lock.lock().await;
        self.reload_admin_index_inner().await
    }

    async fn ensure_index_loaded(&self) -> ApiResult<()> {
        {
            let guard = self.admin_index.read().await;
            if guard.loaded {
                return Ok(());
            }
        }
        let _lock = self.reload_lock.lock().await;
        {
            let guard = self.admin_index.read().await;
            if guard.loaded {
                return Ok(());
            }
        }
        self.reload_admin_index_inner().await?;
        Ok(())
    }

    async fn reload_admin_index_inner(&self) -> ApiResult<usize> {
        let rows = sqlx::query(
            "SELECT id, name, alternate_names, country_code, country_name,
                    admin1_code, admin1_name, admin2_code, admin2_name,
                    latitude, longitude, population, modification_date
             FROM geo_admin_places",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut nodes = Vec::with_capacity(rows.len());
        for row in rows {
            let lat: f64 = row.try_get("latitude")?;
            let lon: f64 = row.try_get("longitude")?;
            let cc: String = row.try_get("country_code")?;
            let country_name: Option<String> = row.try_get("country_name")?;
            let cc_trimmed = cc.trim().to_uppercase();
            if let Some(ref cn) = country_name
                && !cn.trim().is_empty()
            {
                self.country_names.insert(cc_trimmed.clone(), cn.clone());
            }
            let place = AdminPlace {
                id: row.try_get("id")?,
                name: row.try_get("name")?,
                alternate_names: row.try_get("alternate_names")?,
                country_code: cc_trimmed,
                country_name,
                admin1_code: row.try_get("admin1_code")?,
                admin1_name: row.try_get("admin1_name")?,
                admin2_code: row.try_get("admin2_code")?,
                admin2_name: row.try_get("admin2_name")?,
                latitude: lat,
                longitude: lon,
                population: row.try_get("population")?,
                modification_date: row.try_get("modification_date")?,
            };
            nodes.push(AdminPlaceNode {
                unit_xyz: lat_lon_to_unit_xyz(lat, lon),
                place,
            });
        }

        let count = nodes.len();
        let tree = RTree::bulk_load(nodes);

        let max_poi_radius: f64 = sqlx::query_scalar(
            "SELECT GREATEST(COALESCE(MAX(radius_m), 150.0)::double precision, $1) FROM geo_pois",
        )
        .bind(MIN_POI_SEARCH_BOX_M)
        .fetch_one(self.db.pool())
        .await?;

        let ds_rows = sqlx::query("SELECT name, version FROM geo_datasets")
            .fetch_all(self.db.pool())
            .await?;
        self.dataset_versions.clear();
        for row in ds_rows {
            let name: String = row.try_get("name")?;
            let version: String = row.try_get("version")?;
            self.dataset_versions.insert(name, version);
        }

        let ne_rows = sqlx::query("SELECT iso_a2, admin_name FROM naturalearth_countries")
            .fetch_all(self.db.pool())
            .await?;
        for row in ne_rows {
            let iso: String = row.try_get("iso_a2")?;
            let admin_name: String = row.try_get("admin_name")?;
            let iso_trimmed = iso.trim().to_uppercase();
            self.country_names.entry(iso_trimmed).or_insert(admin_name);
        }

        let mut guard = self.admin_index.write().await;
        guard.loaded = true;
        guard.tree = tree;
        guard.max_poi_radius_m = max_poi_radius;

        tracing::debug!(admin_places = count, max_poi_radius, "reloaded geo admin R-Tree index");
        Ok(count)
    }

    pub async fn admin_index_len(&self) -> usize {
        self.admin_index.read().await.tree.size()
    }

    /// Sub-millisecond nearest admin place lookup using the in-memory `rstar::RTree`.
    pub async fn nearest_admin_place(&self, lat: f64, lon: f64) -> ApiResult<Option<(AdminPlace, f64)>> {
        validate_coords(lat, lon)?;
        self.ensure_index_loaded().await?;
        let target = lat_lon_to_unit_xyz(lat, lon);
        let guard = self.admin_index.read().await;
        let Some(node) = guard.tree.nearest_neighbor(target) else {
            return Ok(None);
        };
        let dist_m = haversine_meters(lat, lon, node.place.latitude, node.place.longitude);
        Ok(Some((node.place.clone(), dist_m)))
    }

    /// On-disk PostgreSQL `earthdistance` lookup for street/house-number addresses within 75m.
    pub async fn lookup_nearest_address(&self, lat: f64, lon: f64) -> ApiResult<Option<GeoAddressMatch>> {
        validate_coords(lat, lon)?;
        let row = sqlx::query(
            "SELECT id, house_number, street, neighbourhood, city, postcode, admin1_name,
                    country_code, latitude, longitude, source,
                    public.earth_distance(
                        public.ll_to_earth_public(latitude, longitude),
                        public.ll_to_earth_public($1, $2)
                    ) AS dist_m
             FROM geo_addresses
             WHERE public.ll_to_earth_public(latitude, longitude) <@ public.earth_box(public.ll_to_earth_public($1, $2), $3)
               AND public.earth_distance(
                        public.ll_to_earth_public(latitude, longitude),
                        public.ll_to_earth_public($1, $2)
                   ) <= $3
             ORDER BY dist_m ASC
             LIMIT 1",
        )
        .bind(lat)
        .bind(lon)
        .bind(ADDRESS_RADIUS_M)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let cc: String = row.try_get("country_code")?;
        Ok(Some(GeoAddressMatch {
            id: row.try_get("id")?,
            house_number: row.try_get("house_number")?,
            street: row.try_get("street")?,
            neighbourhood: row.try_get("neighbourhood")?,
            city: row.try_get("city")?,
            postcode: row.try_get("postcode")?,
            admin1_name: row.try_get("admin1_name")?,
            country_code: cc.trim().to_uppercase(),
            latitude: row.try_get("latitude")?,
            longitude: row.try_get("longitude")?,
            source: row.try_get("source")?,
            distance_m: row.try_get("dist_m")?,
        }))
    }

    /// On-disk PostgreSQL `earthdistance` lookup for POIs within `GREATEST(radius_m, 150.0)`,
    /// ranked by `importance / (1 + distance / 50)`.
    pub async fn lookup_best_poi(&self, lat: f64, lon: f64) -> ApiResult<Option<GeoPoiMatch>> {
        validate_coords(lat, lon)?;
        self.ensure_index_loaded().await?;
        let box_m = {
            let guard = self.admin_index.read().await;
            guard.max_poi_radius_m.max(MIN_POI_SEARCH_BOX_M)
        };

        let row = sqlx::query(
            "SELECT id, name, alternate_names, category, subcategory, brand,
                    house_number, street, city, country_code, latitude, longitude,
                    radius_m, importance, source,
                    public.earth_distance(
                        public.ll_to_earth_public(latitude, longitude),
                        public.ll_to_earth_public($1, $2)
                    ) AS dist_m,
                    (importance::double precision / (1.0 + public.earth_distance(
                        public.ll_to_earth_public(latitude, longitude),
                        public.ll_to_earth_public($1, $2)
                    ) / 50.0)) AS rank_score
             FROM geo_pois
             WHERE public.ll_to_earth_public(latitude, longitude) <@ public.earth_box(public.ll_to_earth_public($1, $2), $3)
               AND public.earth_distance(
                        public.ll_to_earth_public(latitude, longitude),
                        public.ll_to_earth_public($1, $2)
                   ) <= GREATEST(radius_m, $4)::double precision
             ORDER BY rank_score DESC, dist_m ASC
             LIMIT 1",
        )
        .bind(lat)
        .bind(lon)
        .bind(box_m)
        .bind(MIN_POI_RADIUS_M)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let cc: String = row.try_get("country_code")?;
        Ok(Some(GeoPoiMatch {
            id: row.try_get("id")?,
            name: row.try_get("name")?,
            alternate_names: row.try_get("alternate_names")?,
            category: row.try_get("category")?,
            subcategory: row.try_get("subcategory")?,
            brand: row.try_get("brand")?,
            house_number: row.try_get("house_number")?,
            street: row.try_get("street")?,
            city: row.try_get("city")?,
            country_code: cc.trim().to_uppercase(),
            latitude: row.try_get("latitude")?,
            longitude: row.try_get("longitude")?,
            radius_m: row.try_get("radius_m")?,
            importance: row.try_get("importance")?,
            source: row.try_get("source")?,
            distance_m: row.try_get("dist_m")?,
            score: row.try_get("rank_score")?,
        }))
    }

    async fn lookup_naturalearth_fallback(&self, lat: f64, lon: f64) -> ApiResult<Option<(String, String)>> {
        let row = sqlx::query(
            "SELECT admin_name, iso_a2
             FROM naturalearth_countries
             WHERE $1 BETWEEN min_lat AND max_lat
               AND (
                   (min_lon <= max_lon AND $2 BETWEEN min_lon AND max_lon)
                   OR (min_lon > max_lon AND ($2 >= min_lon OR $2 <= max_lon))
               )
             ORDER BY (max_lat - min_lat) * (
                 CASE WHEN min_lon <= max_lon THEN max_lon - min_lon
                      ELSE (180.0 - min_lon) + (max_lon + 180.0)
                 END
             ) ASC,
             public.earth_distance(
                 public.ll_to_earth_public(centroid_lat, centroid_lon),
                 public.ll_to_earth_public($1, $2)
             ) ASC
             LIMIT 1",
        )
        .bind(lat)
        .bind(lon)
        .fetch_optional(self.db.pool())
        .await?;

        Ok(row.map(|r| {
            let admin_name: String = r.get("admin_name");
            let iso: String = r.get("iso_a2");
            (admin_name, iso.trim().to_uppercase())
        }))
    }

    async fn resolve_country_name(&self, country_code: &str) -> ApiResult<Option<String>> {
        let cc = country_code.trim().to_uppercase();
        if let Some(found) = self.country_names.get(&cc) {
            return Ok(Some(found.value().clone()));
        }
        let name: Option<String> = sqlx::query_scalar(
            "SELECT admin_name FROM naturalearth_countries WHERE iso_a2 = $1 LIMIT 1",
        )
        .bind(&cc)
        .fetch_optional(self.db.pool())
        .await?;
        if let Some(ref n) = name {
            self.country_names.insert(cc, n.clone());
        }
        Ok(name)
    }

    fn dataset_version_summary(&self) -> Option<String> {
        if self.dataset_versions.is_empty() {
            return None;
        }
        let mut parts: Vec<String> = self
            .dataset_versions
            .iter()
            .map(|entry| format!("{}:{}", entry.key(), entry.value()))
            .collect();
        parts.sort();
        Some(parts.join(","))
    }

    /// Resolve `(lat, lon)` and atomically persist `asset_locations` + `asset_exif`
    /// (`city`, `state`, `country`) while strictly respecting `asset_exif.locked_properties`.
    pub async fn resolve_and_persist_asset_location(
        &self,
        asset_id: AssetId,
        lat: f64,
        lon: f64,
    ) -> ApiResult<Option<ReverseGeocodeResult>> {
        let resolved = self.reverse_geocode(lat, lon).await?;
        let Some(ref loc) = resolved else {
            return Ok(None);
        };

        let mut tx = self.db.begin().await?;
        let aid = asset_id.into_inner();

        sqlx::query(
            "INSERT INTO asset_locations (
                asset_id, formatted_address, house_number, street, neighbourhood,
                city, state, postcode, country, country_code,
                poi_id, poi_name, poi_category, confidence, dataset_version, resolved_at
             ) VALUES (
                $1, $2, $3, $4, $5,
                $6, $7, $8, $9, $10,
                $11, $12, $13, $14, $15, clock_timestamp()
             )
             ON CONFLICT (asset_id) DO UPDATE SET
                formatted_address = EXCLUDED.formatted_address,
                house_number = EXCLUDED.house_number,
                street = EXCLUDED.street,
                neighbourhood = EXCLUDED.neighbourhood,
                city = EXCLUDED.city,
                state = EXCLUDED.state,
                postcode = EXCLUDED.postcode,
                country = EXCLUDED.country,
                country_code = EXCLUDED.country_code,
                poi_id = EXCLUDED.poi_id,
                poi_name = EXCLUDED.poi_name,
                poi_category = EXCLUDED.poi_category,
                confidence = EXCLUDED.confidence,
                dataset_version = EXCLUDED.dataset_version,
                resolved_at = clock_timestamp()",
        )
        .bind(aid)
        .bind(&loc.formatted_address)
        .bind(&loc.house_number)
        .bind(&loc.street)
        .bind(&loc.neighbourhood)
        .bind(&loc.city)
        .bind(&loc.state)
        .bind(&loc.postcode)
        .bind(&loc.country)
        .bind(&loc.country_code)
        .bind(loc.poi_id)
        .bind(&loc.poi_name)
        .bind(&loc.poi_category)
        .bind(loc.confidence)
        .bind(&loc.dataset_version)
        .execute(tx.as_conn())
        .await?;

        sqlx::query(
            "INSERT INTO asset_exif (asset_id, latitude, longitude, city, state, country)
             VALUES ($1, $2, $3, $4, $5, $6)
             ON CONFLICT (asset_id) DO UPDATE SET
                city = CASE
                    WHEN 'city' = ANY(COALESCE(asset_exif.locked_properties, '{}'::text[])) THEN asset_exif.city
                    ELSE EXCLUDED.city
                END,
                state = CASE
                    WHEN 'state' = ANY(COALESCE(asset_exif.locked_properties, '{}'::text[])) THEN asset_exif.state
                    ELSE EXCLUDED.state
                END,
                country = CASE
                    WHEN 'country' = ANY(COALESCE(asset_exif.locked_properties, '{}'::text[])) THEN asset_exif.country
                    ELSE EXCLUDED.country
                END",
        )
        .bind(aid)
        .bind(lat)
        .bind(lon)
        .bind(&loc.city)
        .bind(&loc.state)
        .bind(&loc.country)
        .execute(tx.as_conn())
        .await?;

        tx.commit().await?;
        Ok(resolved)
    }

    pub async fn get_asset_location(&self, asset_id: AssetId) -> ApiResult<Option<AssetLocationRecord>> {
        let row = sqlx::query(
            "SELECT asset_id, formatted_address, house_number, street, neighbourhood,
                    city, state, postcode, country, country_code,
                    poi_id, poi_name, poi_category, confidence, dataset_version, resolved_at
             FROM asset_locations
             WHERE asset_id = $1",
        )
        .bind(asset_id.into_inner())
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        let cc: Option<String> = row.try_get("country_code")?;
        Ok(Some(AssetLocationRecord {
            asset_id: AssetId::from_uuid(row.try_get("asset_id")?),
            formatted_address: row.try_get("formatted_address")?,
            house_number: row.try_get("house_number")?,
            street: row.try_get("street")?,
            neighbourhood: row.try_get("neighbourhood")?,
            city: row.try_get("city")?,
            state: row.try_get("state")?,
            postcode: row.try_get("postcode")?,
            country: row.try_get("country")?,
            country_code: cc.map(|c| c.trim().to_uppercase()),
            poi_id: row.try_get("poi_id")?,
            poi_name: row.try_get("poi_name")?,
            poi_category: row.try_get("poi_category")?,
            confidence: row.try_get("confidence")?,
            dataset_version: row.try_get("dataset_version")?,
            resolved_at: row.try_get("resolved_at")?,
        }))
    }

    /// Strip POI and street/house details when `!principal.show_exif()`.
    pub fn redact_for_principal(
        &self,
        loc: ReverseGeocodeResult,
        principal: &Principal,
    ) -> ReverseGeocodeResult {
        redact_for_principal(loc, principal)
    }
}

#[async_trait]
impl GeoResolver for ReverseGeocoderV2 {
    async fn reverse_geocode(&self, lat: f64, lon: f64) -> ApiResult<Option<ReverseGeocodeResult>> {
        validate_coords(lat, lon)?;

        let (enabled, house_numbers_enabled, pois_enabled) = match &self.config {
            Some(cfg) => {
                let sys = cfg.system().await;
                (
                    sys.reverse_geocoding.enabled,
                    sys.reverse_geocoding.house_numbers_enabled,
                    sys.reverse_geocoding.pois_enabled,
                )
            }
            None => (true, true, true),
        };

        if !enabled {
            return Ok(None);
        }

        let admin_hit = match self.nearest_admin_place(lat, lon).await? {
            Some((place, dist_m)) if dist_m <= ADMIN_MAX_DISTANCE_M => Some((place, dist_m)),
            _ => None,
        };

        let addr_hit = if house_numbers_enabled {
            self.lookup_nearest_address(lat, lon).await?
        } else {
            None
        };

        let poi_hit = if pois_enabled {
            self.lookup_best_poi(lat, lon).await?
        } else {
            None
        };

        if admin_hit.is_none() && addr_hit.is_none() && poi_hit.is_none() {
            let Some((admin_name, iso_a2)) = self.lookup_naturalearth_fallback(lat, lon).await? else {
                return Ok(None);
            };
            let dataset_version = self
                .dataset_versions
                .get("naturalearth")
                .map(|v| format!("naturalearth:{}", v.value()))
                .or_else(|| self.dataset_version_summary());
            return Ok(Some(ReverseGeocodeResult {
                formatted_address: Some(admin_name.clone()),
                house_number: None,
                street: None,
                neighbourhood: None,
                city: None,
                state: None,
                postcode: None,
                country: Some(admin_name),
                country_code: Some(iso_a2),
                poi_id: None,
                poi_name: None,
                poi_category: None,
                confidence: 0.35,
                dataset_version,
            }));
        }

        let city = addr_hit
            .as_ref()
            .and_then(|a| a.city.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| admin_hit.as_ref().map(|(p, _)| p.name.clone()))
            .or_else(|| poi_hit.as_ref().and_then(|p| p.city.clone()).filter(|s| !s.is_empty()));

        let state = addr_hit
            .as_ref()
            .and_then(|a| a.admin1_name.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                admin_hit
                    .as_ref()
                    .and_then(|(p, _)| p.admin1_name.clone())
                    .filter(|s| !s.is_empty())
            });

        let country_code = addr_hit
            .as_ref()
            .map(|a| a.country_code.clone())
            .or_else(|| admin_hit.as_ref().map(|(p, _)| p.country_code.clone()))
            .or_else(|| poi_hit.as_ref().map(|p| p.country_code.clone()));

        let country = match admin_hit.as_ref().and_then(|(p, _)| p.country_name.clone()) {
            Some(c) if !c.is_empty() => Some(c),
            _ => match country_code.as_deref() {
                Some(cc) => self.resolve_country_name(cc).await?,
                None => None,
            },
        };

        let house_number = addr_hit
            .as_ref()
            .and_then(|a| a.house_number.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                poi_hit
                    .as_ref()
                    .and_then(|p| p.house_number.clone())
                    .filter(|s| !s.is_empty())
            });

        let street = addr_hit
            .as_ref()
            .map(|a| a.street.clone())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                poi_hit
                    .as_ref()
                    .and_then(|p| p.street.clone())
                    .filter(|s| !s.is_empty())
            });

        let neighbourhood = addr_hit
            .as_ref()
            .and_then(|a| a.neighbourhood.clone())
            .filter(|s| !s.is_empty());

        let postcode = addr_hit
            .as_ref()
            .and_then(|a| a.postcode.clone())
            .filter(|s| !s.is_empty());

        let poi_id = poi_hit.as_ref().map(|p| p.id);
        let poi_name = poi_hit.as_ref().map(|p| p.name.clone());
        let poi_category = poi_hit.as_ref().map(|p| p.category.clone());

        let formatted_address = format_address_parts(
            house_number.as_deref(),
            street.as_deref(),
            neighbourhood.as_deref(),
            city.as_deref(),
            state.as_deref(),
            postcode.as_deref(),
            country.as_deref(),
            poi_name.as_deref(),
        );

        let confidence = match (&addr_hit, &poi_hit, &admin_hit) {
            (Some(_), Some(_), _) => 0.98,
            (Some(_), None, _) => 0.94,
            (None, Some(_), _) => 0.88,
            (None, None, Some((_, dist_m))) => {
                if *dist_m <= 5_000.0 {
                    0.80
                } else if *dist_m <= 25_000.0 {
                    0.65
                } else {
                    0.50
                }
            }
            (None, None, None) => 0.35,
        };

        Ok(Some(ReverseGeocodeResult {
            formatted_address,
            house_number,
            street,
            neighbourhood,
            city,
            state,
            postcode,
            country,
            country_code,
            poi_id,
            poi_name,
            poi_category,
            confidence,
            dataset_version: self.dataset_version_summary(),
        }))
    }
}

/// Strip POI and street/house-level details when `!principal.show_exif()`,
/// rebuilding `formatted_address` strictly from `(city, state, country)`.
pub fn redact_for_principal(mut loc: ReverseGeocodeResult, principal: &Principal) -> ReverseGeocodeResult {
    if principal.show_exif() {
        return loc;
    }
    loc.poi_id = None;
    loc.poi_name = None;
    loc.poi_category = None;
    loc.house_number = None;
    loc.street = None;
    loc.neighbourhood = None;
    loc.postcode = None;
    loc.formatted_address = format_address_parts(
        None,
        None,
        None,
        loc.city.as_deref(),
        loc.state.as_deref(),
        None,
        loc.country.as_deref(),
        None,
    );
    loc
}

pub fn validate_coords(lat: f64, lon: f64) -> Result<(), GeoError> {
    if !lat.is_finite() || !lon.is_finite() || !(-90.0..=90.0).contains(&lat) || !(-180.0..=180.0).contains(&lon) {
        return Err(GeoError::InvalidCoordinates { lat, lon });
    }
    Ok(())
}

/// Great-circle haversine distance in meters.
pub fn haversine_meters(lat1: f64, lon1: f64, lat2: f64, lon2: f64) -> f64 {
    let phi1 = lat1.to_radians();
    let phi2 = lat2.to_radians();
    let d_phi = (lat2 - lat1).to_radians();
    let d_lambda = (lon2 - lon1).to_radians();

    let sin_dphi = (d_phi / 2.0).sin();
    let sin_dlambda = (d_lambda / 2.0).sin();
    let a = sin_dphi * sin_dphi + phi1.cos() * phi2.cos() * sin_dlambda * sin_dlambda;
    let c = 2.0 * a.sqrt().min(1.0).asin();
    EARTH_RADIUS_M * c
}

#[inline]
fn lat_lon_to_unit_xyz(lat: f64, lon: f64) -> [f64; 3] {
    let lat_rad = lat.to_radians();
    let lon_rad = lon.to_radians();
    let cos_lat = lat_rad.cos();
    [cos_lat * lon_rad.cos(), cos_lat * lon_rad.sin(), lat_rad.sin()]
}

#[allow(clippy::too_many_arguments)]
fn format_address_parts(
    house_number: Option<&str>,
    street: Option<&str>,
    neighbourhood: Option<&str>,
    city: Option<&str>,
    state: Option<&str>,
    postcode: Option<&str>,
    country: Option<&str>,
    poi_name: Option<&str>,
) -> Option<String> {
    let mut parts: Vec<String> = Vec::with_capacity(6);

    let street_line = match (house_number, street) {
        (Some(hn), Some(st)) if !hn.trim().is_empty() && !st.trim().is_empty() => {
            Some(format!("{} {}", hn.trim(), st.trim()))
        }
        (_, Some(st)) if !st.trim().is_empty() => Some(st.trim().to_string()),
        _ => None,
    };

    if let Some(s) = street_line {
        parts.push(s);
    } else if let Some(poi) = poi_name.filter(|s| !s.trim().is_empty()) {
        parts.push(poi.trim().to_string());
    }

    for candidate in [neighbourhood, city, state, postcode, country].into_iter().flatten() {
        let trimmed = candidate.trim();
        if trimmed.is_empty() {
            continue;
        }
        let already_present = parts
            .iter()
            .any(|existing| existing.eq_ignore_ascii_case(trimmed));
        if !already_present {
            parts.push(trimmed.to_string());
        }
    }

    if parts.is_empty() {
        None
    } else {
        Some(parts.join(", "))
    }
}
