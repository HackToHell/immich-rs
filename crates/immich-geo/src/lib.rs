//! immich-geo: Reverse Geocoding v2 (rstar admin + PG earthdistance addresses/POIs + naturalearth fallback), map clustering.

pub mod error;
pub mod geocoder;
pub mod importer;
pub mod map;
pub mod models;

pub use error::GeoError;
pub use geocoder::{haversine_meters, redact_for_principal, validate_coords, ReverseGeocoderV2};
pub use importer::{
    GeoDatasetImporter, GeoNamesLookups, DATASET_GEONAMES, DATASET_NATURALEARTH,
    DATASET_OSM_ADDRESSES, DATASET_OSM_POIS, LICENSE_GEONAMES, LICENSE_NATURALEARTH, LICENSE_OSM,
};
pub use map::{encode_geohash, MapService};
pub use models::{
    AdminPlace, AssetLocationRecord, GeoAddressMatch, GeoBoundingBox, GeoDatasetInfo, GeoPoiMatch,
    ImportStats, MapClusterDto, MapMarkerDto, MapMarkersQuery, PlaceSearchResultDto, PlaceSource,
};
