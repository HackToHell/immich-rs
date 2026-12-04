use chrono::{DateTime, NaiveDate, Utc};
use immich_core::AssetId;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeoDatasetInfo {
    pub name: String,
    pub version: String,
    pub license: String,
    pub imported_at: DateTime<Utc>,
    pub record_count: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AdminPlace {
    pub id: i64,
    pub name: String,
    pub alternate_names: Option<String>,
    pub country_code: String,
    pub country_name: Option<String>,
    pub admin1_code: Option<String>,
    pub admin1_name: Option<String>,
    pub admin2_code: Option<String>,
    pub admin2_name: Option<String>,
    pub latitude: f64,
    pub longitude: f64,
    pub population: i32,
    pub modification_date: NaiveDate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeoAddressMatch {
    pub id: Uuid,
    pub house_number: Option<String>,
    pub street: String,
    pub neighbourhood: Option<String>,
    pub city: Option<String>,
    pub postcode: Option<String>,
    pub admin1_name: Option<String>,
    pub country_code: String,
    pub latitude: f64,
    pub longitude: f64,
    pub source: String,
    pub distance_m: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeoPoiMatch {
    pub id: Uuid,
    pub name: String,
    pub alternate_names: Option<String>,
    pub category: String,
    pub subcategory: Option<String>,
    pub brand: Option<String>,
    pub house_number: Option<String>,
    pub street: Option<String>,
    pub city: Option<String>,
    pub country_code: String,
    pub latitude: f64,
    pub longitude: f64,
    pub radius_m: f32,
    pub importance: f32,
    pub source: String,
    pub distance_m: f64,
    pub score: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AssetLocationRecord {
    pub asset_id: AssetId,
    pub formatted_address: Option<String>,
    pub house_number: Option<String>,
    pub street: Option<String>,
    pub neighbourhood: Option<String>,
    pub city: Option<String>,
    pub state: Option<String>,
    pub postcode: Option<String>,
    pub country: Option<String>,
    pub country_code: Option<String>,
    pub poi_id: Option<Uuid>,
    pub poi_name: Option<String>,
    pub poi_category: Option<String>,
    pub confidence: f32,
    pub dataset_version: Option<String>,
    pub resolved_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GeoBoundingBox {
    pub min_lat: f64,
    pub max_lat: f64,
    pub min_lon: f64,
    pub max_lon: f64,
}

impl GeoBoundingBox {
    pub fn validate(&self) -> Result<(), crate::error::GeoError> {
        if !self.min_lat.is_finite()
            || !self.max_lat.is_finite()
            || !self.min_lon.is_finite()
            || !self.max_lon.is_finite()
        {
            return Err(crate::error::GeoError::InvalidBoundingBox(
                "bounding box coordinates must be finite".into(),
            ));
        }
        if self.min_lat < -90.0
            || self.max_lat > 90.0
            || self.min_lat > self.max_lat
            || self.min_lon < -180.0
            || self.min_lon > 180.0
            || self.max_lon < -180.0
            || self.max_lon > 180.0
        {
            return Err(crate::error::GeoError::InvalidBoundingBox(format!(
                "out-of-range bbox: lat=[{}, {}], lon=[{}, {}]",
                self.min_lat, self.max_lat, self.min_lon, self.max_lon
            )));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MapMarkersQuery {
    pub is_favorite: Option<bool>,
    pub is_archived: Option<bool>,
    #[serde(default)]
    pub with_partners: bool,
    pub file_created_after: Option<DateTime<Utc>>,
    pub file_created_before: Option<DateTime<Utc>>,
    pub bbox: Option<GeoBoundingBox>,
    pub album_id: Option<immich_core::AlbumId>,
    pub limit: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MapMarkerDto {
    pub id: AssetId,
    pub lat: f64,
    pub lon: f64,
    pub city: Option<String>,
    pub state: Option<String>,
    pub country: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MapClusterDto {
    pub lat: f64,
    pub lon: f64,
    pub count: i64,
    pub representative_asset_id: AssetId,
    pub geohash: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaceSource {
    AdminPlace,
    Poi,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlaceSearchResultDto {
    pub source: PlaceSource,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImportStats {
    pub dataset: String,
    pub version: String,
    pub license: String,
    pub records_imported: u64,
    pub records_skipped: u64,
}
