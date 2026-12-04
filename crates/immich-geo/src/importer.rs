use crate::error::GeoError;
use crate::geocoder::validate_coords;
use crate::models::{GeoDatasetInfo, ImportStats};
use chrono::{NaiveDate, Utc};
use immich_core::ApiResult;
use immich_db::Db;
use serde::Deserialize;
use serde_json::Value;
use sqlx::Row;
use std::collections::{HashMap, HashSet};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt};
use uuid::Uuid;

pub const DATASET_GEONAMES: &str = "geonames";
pub const LICENSE_GEONAMES: &str = "CC-BY-4.0";

pub const DATASET_OSM_ADDRESSES: &str = "osm_addresses";
pub const LICENSE_OSM: &str = "ODbL-1.0";

pub const DATASET_OSM_POIS: &str = "osm_pois";

pub const DATASET_NATURALEARTH: &str = "naturalearth";
pub const LICENSE_NATURALEARTH: &str = "Public Domain";

const DEFAULT_BATCH_SIZE: usize = 1000;

#[derive(Debug, Clone, Default)]
pub struct GeoNamesLookups {
    pub country_names: HashMap<String, String>,
    pub admin1_names: HashMap<String, String>,
    pub admin2_names: HashMap<String, String>,
}

impl GeoNamesLookups {
    pub fn with_country(mut self, code: impl Into<String>, name: impl Into<String>) -> Self {
        self.country_names
            .insert(code.into().trim().to_uppercase(), name.into());
        self
    }

    pub fn with_admin1(mut self, key: impl Into<String>, name: impl Into<String>) -> Self {
        self.admin1_names.insert(key.into(), name.into());
        self
    }

    pub fn with_admin2(mut self, key: impl Into<String>, name: impl Into<String>) -> Self {
        self.admin2_names.insert(key.into(), name.into());
        self
    }
}

#[derive(Debug, Clone)]
struct AdminPlaceRow {
    id: i64,
    name: String,
    alternate_names: Option<String>,
    country_code: String,
    country_name: Option<String>,
    admin1_code: Option<String>,
    admin1_name: Option<String>,
    admin2_code: Option<String>,
    admin2_name: Option<String>,
    latitude: f64,
    longitude: f64,
    population: i32,
    modification_date: NaiveDate,
}

#[derive(Debug, Clone, Deserialize)]
struct OsmAddressInput {
    id: Option<Uuid>,
    house_number: Option<String>,
    street: String,
    neighbourhood: Option<String>,
    city: Option<String>,
    postcode: Option<String>,
    #[serde(alias = "state")]
    admin1_name: Option<String>,
    country_code: String,
    #[serde(alias = "latitude")]
    lat: f64,
    #[serde(alias = "longitude")]
    lon: f64,
    source: Option<String>,
}

#[derive(Debug, Clone)]
struct AddressRow {
    id: Uuid,
    house_number: Option<String>,
    street: String,
    neighbourhood: Option<String>,
    city: Option<String>,
    postcode: Option<String>,
    admin1_name: Option<String>,
    country_code: String,
    latitude: f64,
    longitude: f64,
    source: String,
}

#[derive(Debug, Clone, Deserialize)]
struct PoiInput {
    id: Option<Uuid>,
    name: String,
    alternate_names: Option<String>,
    category: String,
    subcategory: Option<String>,
    brand: Option<String>,
    house_number: Option<String>,
    street: Option<String>,
    city: Option<String>,
    country_code: String,
    #[serde(alias = "latitude")]
    lat: f64,
    #[serde(alias = "longitude")]
    lon: f64,
    radius_m: Option<f32>,
    importance: Option<f32>,
    source: Option<String>,
}

#[derive(Debug, Clone)]
struct PoiRow {
    id: Uuid,
    name: String,
    alternate_names: Option<String>,
    category: String,
    subcategory: Option<String>,
    brand: Option<String>,
    house_number: Option<String>,
    street: Option<String>,
    city: Option<String>,
    country_code: String,
    latitude: f64,
    longitude: f64,
    radius_m: f32,
    importance: f32,
    source: String,
}

#[derive(Debug, Clone, Deserialize)]
struct NaturalEarthInput {
    #[serde(alias = "name", alias = "ADMIN", alias = "admin")]
    admin_name: String,
    #[serde(alias = "country_code", alias = "ISO_A2", alias = "iso2")]
    iso_a2: String,
    min_lat: Option<f64>,
    max_lat: Option<f64>,
    min_lon: Option<f64>,
    max_lon: Option<f64>,
    bbox: Option<[f64; 4]>,
    centroid_lat: Option<f64>,
    centroid_lon: Option<f64>,
    geojson: Option<Value>,
}

#[derive(Debug, Clone)]
struct NaturalEarthRow {
    admin_name: String,
    iso_a2: String,
    min_lat: f64,
    max_lat: f64,
    min_lon: f64,
    max_lon: f64,
    centroid_lat: f64,
    centroid_lon: f64,
    geojson: Option<Value>,
}

#[derive(Clone)]
pub struct GeoDatasetImporter {
    db: Db,
    batch_size: usize,
}

impl GeoDatasetImporter {
    pub fn new(db: Db) -> Self {
        Self {
            db,
            batch_size: DEFAULT_BATCH_SIZE,
        }
    }

    pub fn with_batch_size(mut self, batch_size: usize) -> Self {
        self.batch_size = batch_size.max(1);
        self
    }

    pub async fn list_datasets(&self) -> ApiResult<Vec<GeoDatasetInfo>> {
        let rows = sqlx::query(
            "SELECT name, version, license, imported_at, record_count
             FROM geo_datasets
             ORDER BY name ASC",
        )
        .fetch_all(self.db.pool())
        .await?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            out.push(GeoDatasetInfo {
                name: row.try_get("name")?,
                version: row.try_get("version")?,
                license: row.try_get("license")?,
                imported_at: row.try_get("imported_at")?,
                record_count: row.try_get("record_count")?,
            });
        }
        Ok(out)
    }

    pub async fn get_dataset(&self, name: &str) -> ApiResult<Option<GeoDatasetInfo>> {
        let row = sqlx::query(
            "SELECT name, version, license, imported_at, record_count
             FROM geo_datasets
             WHERE name = $1",
        )
        .bind(name)
        .fetch_optional(self.db.pool())
        .await?;

        let Some(row) = row else {
            return Ok(None);
        };
        Ok(Some(GeoDatasetInfo {
            name: row.try_get("name")?,
            version: row.try_get("version")?,
            license: row.try_get("license")?,
            imported_at: row.try_get("imported_at")?,
            record_count: row.try_get("record_count")?,
        }))
    }

    /// Stream and batch-upsert GeoNames TSV (`cities500.txt` format) into `geo_admin_places`.
    pub async fn import_geonames_tsv<R: AsyncBufRead + Unpin>(
        &self,
        reader: R,
        version: &str,
    ) -> ApiResult<ImportStats> {
        self.import_geonames_tsv_with_lookups(reader, version, &GeoNamesLookups::default())
            .await
    }

    /// Stream and batch-upsert GeoNames TSV with optional country/admin1/admin2 name lookup tables.
    pub async fn import_geonames_tsv_with_lookups<R: AsyncBufRead + Unpin>(
        &self,
        reader: R,
        version: &str,
        lookups: &GeoNamesLookups,
    ) -> ApiResult<ImportStats> {
        let mut lines = reader.lines();
        let mut batch: Vec<AdminPlaceRow> = Vec::with_capacity(self.batch_size);
        let mut imported = 0u64;
        let mut skipped = 0u64;
        let mut line_num = 0usize;
        let today = Utc::now().date_naive();

        while let Some(line) = lines.next_line().await.map_err(GeoError::Io)? {
            line_num += 1;
            let trimmed = line.trim_end_matches(['\r', '\n']);
            if trimmed.trim().is_empty() || trimmed.starts_with('#') {
                continue;
            }
            let cols: Vec<&str> = trimmed.split('\t').collect();
            if cols.len() < 15 {
                skipped += 1;
                tracing::debug!(line = line_num, cols = cols.len(), "skipping short GeoNames TSV line");
                continue;
            }

            let Ok(id) = cols[0].trim().parse::<i64>() else {
                skipped += 1;
                continue;
            };
            let name = cols[1].trim();
            if name.is_empty() {
                skipped += 1;
                continue;
            }
            let Ok(lat) = cols[4].trim().parse::<f64>() else {
                skipped += 1;
                continue;
            };
            let Ok(lon) = cols[5].trim().parse::<f64>() else {
                skipped += 1;
                continue;
            };
            if validate_coords(lat, lon).is_err() {
                skipped += 1;
                continue;
            }
            let cc = cols[8].trim().to_uppercase();
            if cc.len() != 2 {
                skipped += 1;
                continue;
            }

            let alt_names = non_empty(cols[3]);
            let admin1_code = non_empty(cols[10]);
            let admin2_code = non_empty(cols[11]);
            let population = cols[14]
                .trim()
                .parse::<i64>()
                .unwrap_or(0)
                .clamp(0, i32::MAX as i64) as i32;
            let modification_date = cols
                .get(18)
                .and_then(|s| NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").ok())
                .unwrap_or(today);

            let country_name = lookups.country_names.get(&cc).cloned();
            let admin1_name = admin1_code
                .as_deref()
                .and_then(|a1| lookups.admin1_names.get(&format!("{cc}.{a1}")).cloned())
                .or_else(|| admin1_code.clone().filter(|s| !s.chars().all(|c| c.is_ascii_digit())));
            let admin2_name = match (admin1_code.as_deref(), admin2_code.as_deref()) {
                (Some(a1), Some(a2)) => lookups
                    .admin2_names
                    .get(&format!("{cc}.{a1}.{a2}"))
                    .cloned(),
                _ => None,
            };

            batch.push(AdminPlaceRow {
                id,
                name: name.to_string(),
                alternate_names: alt_names,
                country_code: cc,
                country_name,
                admin1_code,
                admin1_name,
                admin2_code,
                admin2_name,
                latitude: lat,
                longitude: lon,
                population,
                modification_date,
            });

            if batch.len() >= self.batch_size {
                imported += self.flush_admin_places(&mut batch).await?;
            }
        }

        if !batch.is_empty() {
            imported += self.flush_admin_places(&mut batch).await?;
        }

        self.upsert_dataset_provenance(
            DATASET_GEONAMES,
            version,
            LICENSE_GEONAMES,
            "SELECT COUNT(*) FROM geo_admin_places",
        )
        .await?;

        Ok(ImportStats {
            dataset: DATASET_GEONAMES.to_string(),
            version: version.to_string(),
            license: LICENSE_GEONAMES.to_string(),
            records_imported: imported,
            records_skipped: skipped,
        })
    }

    async fn flush_admin_places(&self, batch: &mut Vec<AdminPlaceRow>) -> ApiResult<u64> {
        let mut dedup: HashMap<i64, AdminPlaceRow> = HashMap::with_capacity(batch.len());
        for row in batch.drain(..) {
            dedup.insert(row.id, row);
        }
        let rows: Vec<AdminPlaceRow> = dedup.into_values().collect();
        let count = rows.len() as u64;
        if rows.is_empty() {
            return Ok(0);
        }

        let mut ids = Vec::with_capacity(rows.len());
        let mut names = Vec::with_capacity(rows.len());
        let mut alt_names = Vec::with_capacity(rows.len());
        let mut country_codes = Vec::with_capacity(rows.len());
        let mut country_names = Vec::with_capacity(rows.len());
        let mut admin1_codes = Vec::with_capacity(rows.len());
        let mut admin1_names = Vec::with_capacity(rows.len());
        let mut admin2_codes = Vec::with_capacity(rows.len());
        let mut admin2_names = Vec::with_capacity(rows.len());
        let mut lats = Vec::with_capacity(rows.len());
        let mut lons = Vec::with_capacity(rows.len());
        let mut pops = Vec::with_capacity(rows.len());
        let mut mod_dates = Vec::with_capacity(rows.len());

        for r in rows {
            ids.push(r.id);
            names.push(r.name);
            alt_names.push(r.alternate_names);
            country_codes.push(r.country_code);
            country_names.push(r.country_name);
            admin1_codes.push(r.admin1_code);
            admin1_names.push(r.admin1_name);
            admin2_codes.push(r.admin2_code);
            admin2_names.push(r.admin2_name);
            lats.push(r.latitude);
            lons.push(r.longitude);
            pops.push(r.population);
            mod_dates.push(r.modification_date);
        }

        let mut tx = self.db.begin_long().await?;
        sqlx::query(
            "INSERT INTO geo_admin_places (
                id, name, alternate_names, country_code, country_name,
                admin1_code, admin1_name, admin2_code, admin2_name,
                latitude, longitude, population, modification_date
             )
             SELECT * FROM UNNEST(
                $1::bigint[], $2::text[], $3::text[], $4::char(2)[], $5::text[],
                $6::text[], $7::text[], $8::text[], $9::text[],
                $10::double precision[], $11::double precision[], $12::integer[], $13::date[]
             )
             ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                alternate_names = EXCLUDED.alternate_names,
                country_code = EXCLUDED.country_code,
                country_name = COALESCE(EXCLUDED.country_name, geo_admin_places.country_name),
                admin1_code = EXCLUDED.admin1_code,
                admin1_name = COALESCE(EXCLUDED.admin1_name, geo_admin_places.admin1_name),
                admin2_code = EXCLUDED.admin2_code,
                admin2_name = COALESCE(EXCLUDED.admin2_name, geo_admin_places.admin2_name),
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                population = EXCLUDED.population,
                modification_date = EXCLUDED.modification_date",
        )
        .bind(&ids)
        .bind(&names)
        .bind(&alt_names)
        .bind(&country_codes)
        .bind(&country_names)
        .bind(&admin1_codes)
        .bind(&admin1_names)
        .bind(&admin2_codes)
        .bind(&admin2_names)
        .bind(&lats)
        .bind(&lons)
        .bind(&pops)
        .bind(&mod_dates)
        .execute(tx.as_conn())
        .await?;
        tx.commit().await?;

        Ok(count)
    }

    /// Stream and batch-upsert OSM / Pelias NDJSON into `geo_addresses`.
    pub async fn import_osm_addresses_ndjson<R: AsyncBufRead + Unpin>(
        &self,
        reader: R,
        version: &str,
    ) -> ApiResult<ImportStats> {
        let mut lines = reader.lines();
        let mut batch: Vec<AddressRow> = Vec::with_capacity(self.batch_size);
        let mut imported = 0u64;
        let mut skipped = 0u64;
        let mut line_num = 0usize;

        while let Some(line) = lines.next_line().await.map_err(GeoError::Io)? {
            line_num += 1;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let input: OsmAddressInput = serde_json::from_str(trimmed).map_err(|e| GeoError::InvalidRecord {
                line: line_num,
                message: format!("invalid address JSON: {e}"),
            })?;

            let street = input.street.trim().to_string();
            let cc = input.country_code.trim().to_uppercase();
            if street.is_empty() || cc.len() != 2 || validate_coords(input.lat, input.lon).is_err() {
                skipped += 1;
                continue;
            }

            let source = input
                .source
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("osm")
                .to_string();

            let house_number = input.house_number.as_deref().and_then(non_empty);
            let neighbourhood = input.neighbourhood.as_deref().and_then(non_empty);
            let city = input.city.as_deref().and_then(non_empty);
            let postcode = input.postcode.as_deref().and_then(non_empty);
            let admin1_name = input.admin1_name.as_deref().and_then(non_empty);

            let id = input.id.unwrap_or_else(|| {
                deterministic_uuid(&[
                    b"addr",
                    source.as_bytes(),
                    cc.as_bytes(),
                    city.as_deref().unwrap_or("").as_bytes(),
                    street.as_bytes(),
                    house_number.as_deref().unwrap_or("").as_bytes(),
                    &input.lat.to_bits().to_le_bytes(),
                    &input.lon.to_bits().to_le_bytes(),
                ])
            });

            batch.push(AddressRow {
                id,
                house_number,
                street,
                neighbourhood,
                city,
                postcode,
                admin1_name,
                country_code: cc,
                latitude: input.lat,
                longitude: input.lon,
                source,
            });

            if batch.len() >= self.batch_size {
                imported += self.flush_addresses(&mut batch).await?;
            }
        }

        if !batch.is_empty() {
            imported += self.flush_addresses(&mut batch).await?;
        }

        self.upsert_dataset_provenance(
            DATASET_OSM_ADDRESSES,
            version,
            LICENSE_OSM,
            "SELECT COUNT(*) FROM geo_addresses",
        )
        .await?;

        Ok(ImportStats {
            dataset: DATASET_OSM_ADDRESSES.to_string(),
            version: version.to_string(),
            license: LICENSE_OSM.to_string(),
            records_imported: imported,
            records_skipped: skipped,
        })
    }

    async fn flush_addresses(&self, batch: &mut Vec<AddressRow>) -> ApiResult<u64> {
        let mut dedup: HashMap<Uuid, AddressRow> = HashMap::with_capacity(batch.len());
        for row in batch.drain(..) {
            dedup.insert(row.id, row);
        }
        let rows: Vec<AddressRow> = dedup.into_values().collect();
        let count = rows.len() as u64;
        if rows.is_empty() {
            return Ok(0);
        }

        let mut ids = Vec::with_capacity(rows.len());
        let mut house_numbers = Vec::with_capacity(rows.len());
        let mut streets = Vec::with_capacity(rows.len());
        let mut neighbourhoods = Vec::with_capacity(rows.len());
        let mut cities = Vec::with_capacity(rows.len());
        let mut postcodes = Vec::with_capacity(rows.len());
        let mut admin1_names = Vec::with_capacity(rows.len());
        let mut country_codes = Vec::with_capacity(rows.len());
        let mut lats = Vec::with_capacity(rows.len());
        let mut lons = Vec::with_capacity(rows.len());
        let mut sources = Vec::with_capacity(rows.len());

        for r in rows {
            ids.push(r.id);
            house_numbers.push(r.house_number);
            streets.push(r.street);
            neighbourhoods.push(r.neighbourhood);
            cities.push(r.city);
            postcodes.push(r.postcode);
            admin1_names.push(r.admin1_name);
            country_codes.push(r.country_code);
            lats.push(r.latitude);
            lons.push(r.longitude);
            sources.push(r.source);
        }

        let mut tx = self.db.begin_long().await?;
        sqlx::query(
            "INSERT INTO geo_addresses (
                id, house_number, street, neighbourhood, city, postcode,
                admin1_name, country_code, latitude, longitude, source
             )
             SELECT * FROM UNNEST(
                $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
                $7::text[], $8::char(2)[], $9::double precision[], $10::double precision[], $11::text[]
             )
             ON CONFLICT (id) DO UPDATE SET
                house_number = EXCLUDED.house_number,
                street = EXCLUDED.street,
                neighbourhood = EXCLUDED.neighbourhood,
                city = EXCLUDED.city,
                postcode = EXCLUDED.postcode,
                admin1_name = EXCLUDED.admin1_name,
                country_code = EXCLUDED.country_code,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                source = EXCLUDED.source",
        )
        .bind(&ids)
        .bind(&house_numbers)
        .bind(&streets)
        .bind(&neighbourhoods)
        .bind(&cities)
        .bind(&postcodes)
        .bind(&admin1_names)
        .bind(&country_codes)
        .bind(&lats)
        .bind(&lons)
        .bind(&sources)
        .execute(tx.as_conn())
        .await?;
        tx.commit().await?;

        Ok(count)
    }

    /// Stream and batch-upsert POI NDJSON into `geo_pois`.
    pub async fn import_pois_ndjson<R: AsyncBufRead + Unpin>(
        &self,
        reader: R,
        version: &str,
    ) -> ApiResult<ImportStats> {
        let mut lines = reader.lines();
        let mut batch: Vec<PoiRow> = Vec::with_capacity(self.batch_size);
        let mut imported = 0u64;
        let mut skipped = 0u64;
        let mut line_num = 0usize;

        while let Some(line) = lines.next_line().await.map_err(GeoError::Io)? {
            line_num += 1;
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            let input: PoiInput = serde_json::from_str(trimmed).map_err(|e| GeoError::InvalidRecord {
                line: line_num,
                message: format!("invalid POI JSON: {e}"),
            })?;

            let name = input.name.trim().to_string();
            let category = input.category.trim().to_string();
            let cc = input.country_code.trim().to_uppercase();
            if name.is_empty() || category.is_empty() || cc.len() != 2 || validate_coords(input.lat, input.lon).is_err() {
                skipped += 1;
                continue;
            }

            let source = input
                .source
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("osm")
                .to_string();
            let radius_m = input.radius_m.unwrap_or(50.0).max(1.0);
            let importance = input.importance.unwrap_or(0.5).max(0.0);

            let id = input.id.unwrap_or_else(|| {
                deterministic_uuid(&[
                    b"poi",
                    source.as_bytes(),
                    cc.as_bytes(),
                    category.as_bytes(),
                    name.as_bytes(),
                    &input.lat.to_bits().to_le_bytes(),
                    &input.lon.to_bits().to_le_bytes(),
                ])
            });

            batch.push(PoiRow {
                id,
                name,
                alternate_names: input.alternate_names.as_deref().and_then(non_empty),
                category,
                subcategory: input.subcategory.as_deref().and_then(non_empty),
                brand: input.brand.as_deref().and_then(non_empty),
                house_number: input.house_number.as_deref().and_then(non_empty),
                street: input.street.as_deref().and_then(non_empty),
                city: input.city.as_deref().and_then(non_empty),
                country_code: cc,
                latitude: input.lat,
                longitude: input.lon,
                radius_m,
                importance,
                source,
            });

            if batch.len() >= self.batch_size {
                imported += self.flush_pois(&mut batch).await?;
            }
        }

        if !batch.is_empty() {
            imported += self.flush_pois(&mut batch).await?;
        }

        self.upsert_dataset_provenance(
            DATASET_OSM_POIS,
            version,
            LICENSE_OSM,
            "SELECT COUNT(*) FROM geo_pois",
        )
        .await?;

        Ok(ImportStats {
            dataset: DATASET_OSM_POIS.to_string(),
            version: version.to_string(),
            license: LICENSE_OSM.to_string(),
            records_imported: imported,
            records_skipped: skipped,
        })
    }

    async fn flush_pois(&self, batch: &mut Vec<PoiRow>) -> ApiResult<u64> {
        let mut dedup: HashMap<Uuid, PoiRow> = HashMap::with_capacity(batch.len());
        for row in batch.drain(..) {
            dedup.insert(row.id, row);
        }
        let rows: Vec<PoiRow> = dedup.into_values().collect();
        let count = rows.len() as u64;
        if rows.is_empty() {
            return Ok(0);
        }

        let mut ids = Vec::with_capacity(rows.len());
        let mut names = Vec::with_capacity(rows.len());
        let mut alt_names = Vec::with_capacity(rows.len());
        let mut categories = Vec::with_capacity(rows.len());
        let mut subcategories = Vec::with_capacity(rows.len());
        let mut brands = Vec::with_capacity(rows.len());
        let mut house_numbers = Vec::with_capacity(rows.len());
        let mut streets = Vec::with_capacity(rows.len());
        let mut cities = Vec::with_capacity(rows.len());
        let mut country_codes = Vec::with_capacity(rows.len());
        let mut lats = Vec::with_capacity(rows.len());
        let mut lons = Vec::with_capacity(rows.len());
        let mut radii = Vec::with_capacity(rows.len());
        let mut importances = Vec::with_capacity(rows.len());
        let mut sources = Vec::with_capacity(rows.len());

        for r in rows {
            ids.push(r.id);
            names.push(r.name);
            alt_names.push(r.alternate_names);
            categories.push(r.category);
            subcategories.push(r.subcategory);
            brands.push(r.brand);
            house_numbers.push(r.house_number);
            streets.push(r.street);
            cities.push(r.city);
            country_codes.push(r.country_code);
            lats.push(r.latitude);
            lons.push(r.longitude);
            radii.push(r.radius_m);
            importances.push(r.importance);
            sources.push(r.source);
        }

        let mut tx = self.db.begin_long().await?;
        sqlx::query(
            "INSERT INTO geo_pois (
                id, name, alternate_names, category, subcategory, brand,
                house_number, street, city, country_code, latitude, longitude,
                radius_m, importance, source
             )
             SELECT * FROM UNNEST(
                $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[],
                $7::text[], $8::text[], $9::text[], $10::char(2)[], $11::double precision[], $12::double precision[],
                $13::real[], $14::real[], $15::text[]
             )
             ON CONFLICT (id) DO UPDATE SET
                name = EXCLUDED.name,
                alternate_names = EXCLUDED.alternate_names,
                category = EXCLUDED.category,
                subcategory = EXCLUDED.subcategory,
                brand = EXCLUDED.brand,
                house_number = EXCLUDED.house_number,
                street = EXCLUDED.street,
                city = EXCLUDED.city,
                country_code = EXCLUDED.country_code,
                latitude = EXCLUDED.latitude,
                longitude = EXCLUDED.longitude,
                radius_m = EXCLUDED.radius_m,
                importance = EXCLUDED.importance,
                source = EXCLUDED.source",
        )
        .bind(&ids)
        .bind(&names)
        .bind(&alt_names)
        .bind(&categories)
        .bind(&subcategories)
        .bind(&brands)
        .bind(&house_numbers)
        .bind(&streets)
        .bind(&cities)
        .bind(&country_codes)
        .bind(&lats)
        .bind(&lons)
        .bind(&radii)
        .bind(&importances)
        .bind(&sources)
        .execute(tx.as_conn())
        .await?;
        tx.commit().await?;

        Ok(count)
    }

    /// Import Natural Earth country bounding boxes from JSON array, GeoJSON FeatureCollection, or NDJSON.
    pub async fn import_naturalearth_countries_json<R: AsyncBufRead + Unpin>(
        &self,
        mut reader: R,
        version: &str,
    ) -> ApiResult<ImportStats> {
        let mut raw = String::new();
        reader.read_to_string(&mut raw).await.map_err(GeoError::Io)?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(ImportStats {
                dataset: DATASET_NATURALEARTH.to_string(),
                version: version.to_string(),
                license: LICENSE_NATURALEARTH.to_string(),
                records_imported: 0,
                records_skipped: 0,
            });
        }

        let mut rows: Vec<NaturalEarthRow> = Vec::new();
        let mut skipped = 0u64;

        if trimmed.starts_with('[') {
            let items: Vec<NaturalEarthInput> =
                serde_json::from_str(trimmed).map_err(GeoError::Json)?;
            for item in items {
                match convert_naturalearth_input(item) {
                    Some(r) => rows.push(r),
                    None => skipped += 1,
                }
            }
        } else if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
            if val.get("type").and_then(|v| v.as_str()) == Some("FeatureCollection") {
                if let Some(features) = val.get("features").and_then(|v| v.as_array()) {
                    for feat in features {
                        match parse_geojson_feature(feat) {
                            Some(r) => rows.push(r),
                            None => skipped += 1,
                        }
                    }
                }
            } else {
                let item: NaturalEarthInput = serde_json::from_value(val).map_err(GeoError::Json)?;
                match convert_naturalearth_input(item) {
                    Some(r) => rows.push(r),
                    None => skipped += 1,
                }
            }
        } else {
            // NDJSON fallback
            for (idx, line) in trimmed.lines().enumerate() {
                let l = line.trim();
                if l.is_empty() {
                    continue;
                }
                let item: NaturalEarthInput = serde_json::from_str(l).map_err(|e| GeoError::InvalidRecord {
                    line: idx + 1,
                    message: format!("invalid Natural Earth JSON line: {e}"),
                })?;
                match convert_naturalearth_input(item) {
                    Some(r) => rows.push(r),
                    None => skipped += 1,
                }
            }
        }

        let imported = rows.len() as u64;
        if !rows.is_empty() {
            let mut isos_seen: HashSet<String> = HashSet::new();
            let mut admin_names = Vec::with_capacity(rows.len());
            let mut iso_a2s = Vec::with_capacity(rows.len());
            let mut min_lats = Vec::with_capacity(rows.len());
            let mut max_lats = Vec::with_capacity(rows.len());
            let mut min_lons = Vec::with_capacity(rows.len());
            let mut max_lons = Vec::with_capacity(rows.len());
            let mut c_lats = Vec::with_capacity(rows.len());
            let mut c_lons = Vec::with_capacity(rows.len());
            let mut geojsons = Vec::with_capacity(rows.len());

            for r in rows {
                isos_seen.insert(r.iso_a2.clone());
                admin_names.push(r.admin_name);
                iso_a2s.push(r.iso_a2);
                min_lats.push(r.min_lat);
                max_lats.push(r.max_lat);
                min_lons.push(r.min_lon);
                max_lons.push(r.max_lon);
                c_lats.push(r.centroid_lat);
                c_lons.push(r.centroid_lon);
                geojsons.push(r.geojson);
            }

            let isos_vec: Vec<String> = isos_seen.into_iter().collect();
            let mut tx = self.db.begin_long().await?;
            sqlx::query("DELETE FROM naturalearth_countries WHERE iso_a2 = ANY($1::char(2)[])")
                .bind(&isos_vec)
                .execute(tx.as_conn())
                .await?;

            sqlx::query(
                "INSERT INTO naturalearth_countries (
                    admin_name, iso_a2, min_lat, max_lat, min_lon, max_lon,
                    centroid_lat, centroid_lon, geojson
                 )
                 SELECT * FROM UNNEST(
                    $1::text[], $2::char(2)[], $3::double precision[], $4::double precision[],
                    $5::double precision[], $6::double precision[], $7::double precision[],
                    $8::double precision[], $9::jsonb[]
                 )",
            )
            .bind(&admin_names)
            .bind(&iso_a2s)
            .bind(&min_lats)
            .bind(&max_lats)
            .bind(&min_lons)
            .bind(&max_lons)
            .bind(&c_lats)
            .bind(&c_lons)
            .bind(&geojsons)
            .execute(tx.as_conn())
            .await?;
            tx.commit().await?;
        }

        self.upsert_dataset_provenance(
            DATASET_NATURALEARTH,
            version,
            LICENSE_NATURALEARTH,
            "SELECT COUNT(*) FROM naturalearth_countries",
        )
        .await?;

        Ok(ImportStats {
            dataset: DATASET_NATURALEARTH.to_string(),
            version: version.to_string(),
            license: LICENSE_NATURALEARTH.to_string(),
            records_imported: imported,
            records_skipped: skipped,
        })
    }

    async fn upsert_dataset_provenance(
        &self,
        name: &str,
        version: &str,
        license: &str,
        count_sql: &'static str,
    ) -> ApiResult<()> {
        let count: i64 = sqlx::query_scalar(count_sql)
            .fetch_one(self.db.pool())
            .await?;

        sqlx::query(
            "INSERT INTO geo_datasets (name, version, license, imported_at, record_count)
             VALUES ($1, $2, $3, clock_timestamp(), $4)
             ON CONFLICT (name) DO UPDATE SET
                version = EXCLUDED.version,
                license = EXCLUDED.license,
                imported_at = clock_timestamp(),
                record_count = EXCLUDED.record_count",
        )
        .bind(name)
        .bind(version)
        .bind(license)
        .bind(count)
        .execute(self.db.pool())
        .await?;

        tracing::info!(dataset = name, version, license, record_count = count, "updated geo_datasets provenance");
        Ok(())
    }
}

fn convert_naturalearth_input(input: NaturalEarthInput) -> Option<NaturalEarthRow> {
    let admin_name = input.admin_name.trim().to_string();
    let iso_a2 = input.iso_a2.trim().to_uppercase();
    if admin_name.is_empty() || iso_a2.len() != 2 {
        return None;
    }

    let (min_lat, max_lat, min_lon, max_lon) = match (
        input.min_lat,
        input.max_lat,
        input.min_lon,
        input.max_lon,
        input.bbox,
    ) {
        (Some(min_lat), Some(max_lat), Some(min_lon), Some(max_lon), _) => {
            (min_lat, max_lat, min_lon, max_lon)
        }
        (_, _, _, _, Some([min_lon, min_lat, max_lon, max_lat])) => {
            (min_lat, max_lat, min_lon, max_lon)
        }
        _ => return None,
    };

    if validate_coords(min_lat, min_lon).is_err()
        || validate_coords(max_lat, max_lon).is_err()
        || min_lat > max_lat
    {
        return None;
    }

    let centroid_lat = input.centroid_lat.unwrap_or_else(|| (min_lat + max_lat) / 2.0);
    let centroid_lon = input.centroid_lon.unwrap_or_else(|| {
        if min_lon <= max_lon {
            (min_lon + max_lon) / 2.0
        } else {
            let mid = (min_lon + max_lon + 360.0) / 2.0;
            if mid > 180.0 { mid - 360.0 } else { mid }
        }
    });

    if validate_coords(centroid_lat, centroid_lon).is_err() {
        return None;
    }

    Some(NaturalEarthRow {
        admin_name,
        iso_a2,
        min_lat,
        max_lat,
        min_lon,
        max_lon,
        centroid_lat,
        centroid_lon,
        geojson: input.geojson,
    })
}

fn parse_geojson_feature(feat: &Value) -> Option<NaturalEarthRow> {
    let props = feat.get("properties")?;
    let admin_name = props
        .get("ADMIN")
        .or_else(|| props.get("admin_name"))
        .or_else(|| props.get("name"))
        .and_then(|v| v.as_str())?
        .to_string();
    let iso_a2 = props
        .get("ISO_A2")
        .or_else(|| props.get("iso_a2"))
        .or_else(|| props.get("country_code"))
        .and_then(|v| v.as_str())?
        .to_string();

    let bbox_arr = feat
        .get("bbox")
        .and_then(|v| v.as_array())
        .filter(|a| a.len() == 4)
        .map(|a| {
            [
                a[0].as_f64().unwrap_or(0.0),
                a[1].as_f64().unwrap_or(0.0),
                a[2].as_f64().unwrap_or(0.0),
                a[3].as_f64().unwrap_or(0.0),
            ]
        })
        .or_else(|| feat.get("geometry").and_then(compute_geometry_bbox));

    convert_naturalearth_input(NaturalEarthInput {
        admin_name,
        iso_a2,
        min_lat: None,
        max_lat: None,
        min_lon: None,
        max_lon: None,
        bbox: bbox_arr,
        centroid_lat: None,
        centroid_lon: None,
        geojson: feat.get("geometry").cloned(),
    })
}

fn compute_geometry_bbox(geom: &Value) -> Option<[f64; 4]> {
    let coords = geom.get("coordinates")?;
    let mut min_lon = f64::INFINITY;
    let mut min_lat = f64::INFINITY;
    let mut max_lon = f64::NEG_INFINITY;
    let mut max_lat = f64::NEG_INFINITY;
    let mut count = 0usize;

    fn visit(
        val: &Value,
        min_lon: &mut f64,
        min_lat: &mut f64,
        max_lon: &mut f64,
        max_lat: &mut f64,
        count: &mut usize,
    ) {
        if let Some(arr) = val.as_array() {
            if arr.len() >= 2 && arr[0].is_f64() && arr[1].is_f64() {
                if let (Some(lon), Some(lat)) = (arr[0].as_f64(), arr[1].as_f64()) {
                    *min_lon = min_lon.min(lon);
                    *max_lon = max_lon.max(lon);
                    *min_lat = min_lat.min(lat);
                    *max_lat = max_lat.max(lat);
                    *count += 1;
                }
            } else {
                for child in arr {
                    visit(child, min_lon, min_lat, max_lon, max_lat, count);
                }
            }
        }
    }

    visit(coords, &mut min_lon, &mut min_lat, &mut max_lon, &mut max_lat, &mut count);
    if count > 0 {
        Some([min_lon, min_lat, max_lon, max_lat])
    } else {
        None
    }
}

fn non_empty(s: &str) -> Option<String> {
    let t = s.trim();
    if t.is_empty() {
        None
    } else {
        Some(t.to_string())
    }
}

/// Deterministic 128-bit UUID derived from input key slices (sets RFC 4122 v4 bits).
fn deterministic_uuid(parts: &[&[u8]]) -> Uuid {
    let mut h1: u64 = 0xcbf2_9ce4_8422_2325;
    let mut h2: u64 = 0x8422_2325_cbf2_9ce4;
    for part in parts {
        for &b in *part {
            h1 ^= u64::from(b);
            h1 = h1.wrapping_mul(0x0100_0000_01b3);
            h2 = h2.wrapping_mul(0x9e37_79b9_7f4a_7c15) ^ u64::from(b).wrapping_add(0x517c_c1b7_2722_0a95);
        }
        h1 ^= 0xff;
        h1 = h1.wrapping_mul(0x0100_0000_01b3);
        h2 = h2.rotate_left(17) ^ h1;
    }
    let mut bytes = [0u8; 16];
    bytes[..8].copy_from_slice(&h1.to_be_bytes());
    bytes[8..].copy_from_slice(&h2.to_be_bytes());
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    Uuid::from_bytes(bytes)
}
